//! The socket table: the sockets the runtime owns, each socket's pending requests, and the
//! queue of completions to deliver to the handler.
//!
//! A socket is registered once for read and write edges when it is accepted or created. Each socket records
//! "worth trying to read" (`readable`), "worth trying to write" (`writable`), and "the peer has finished
//! sending" (`read_closed`), and a direction that got `WouldBlock` is not tried again until an event for that
//! direction comes. The runtime keeps this rule because of the way `mio` emulates edge triggering on Windows.
//!
//! - Linux (epoll) and macOS (kqueue): events come only when the state changes. Retrying a blocked direction
//!   ends with one wasted system call.
//! - Windows (IOCP): `mio` emulates edge triggering. It turns off a direction once it has delivered an event
//!   for it (`SockState::feed_event` in `mio` 1.2.5 `src/sys/windows/selector.rs`), and when a read or write on
//!   the socket returns `WouldBlock`, it turns **all** directions registered for that socket back on
//!   (`IoSourceState::do_io` in `src/sys/windows/mod.rs`). If a direction turned back on is ready at that
//!   moment, an event comes again right away. So on a socket registered for both reading and writing, when a
//!   read ends with `WouldBlock`, one more write event comes as long as the socket has room to write. Reading
//!   again on that event and getting `WouldBlock` brings another write event, and this repeats without end
//!   (tens of thousands of times in 0.5 seconds for one idle connection). In the same way, if a socket whose
//!   writes are blocked has unread data, a read event comes again each time the write is retried. With the
//!   rule kept, each `WouldBlock` brings only one more event, and there is nothing to do for that event.
//!
//! Even when a request finishes on the spot, its completion is only queued, and the loop delivers it after the
//! request method returns.
//!
//! Each socket in the read queue is read at most once per round ([`Socks::read_next`]).
//!
//! A read takes buffers only while more than [`RESERVED_BUFS`] are free; the rest are left to `alloc`. A socket
//! about to read when no more are free goes to the back of the wait queue (`waiting`) and leaves the read queue.
//! The wait queue is a doubly linked list through the entries of the socket table ([`WaitList`]), so a socket
//! joins it, leaves it from the front, or leaves it from anywhere (`close`, `cancel_recv`, `disarm_recv`) in
//! constant time.
//! At the start of each round's reading, the sockets at the front of the wait queue are read, in order, while
//! more than `RESERVED_BUFS` buffers are free. So buffers returned before the reading step (timers, messages,
//! accepts) are read into in the same round. So are those returned in the completions the round delivers between
//! reads (after a read that filled its buffers), by the sockets read after that. Those returned after the reading
//! (the completions delivered at its end, `after_completions`) are read into in the next round, which runs without
//! waiting ([`Socks::busy`]). A thread whose receives all wait sleeps in Poll.
//!
//! By default one read is one buffer. If the previous read filled the buffers it took, the
//! next read fills up to `Sizes::read_bufs` buffers (`read_size / buffer_size`, fewer if fewer are free above
//! `RESERVED_BUFS`): with one `readv` if that is more than one buffer ([`Socks::read_one`]). A receive
//! completion is produced for each received buffer, in order. Adaptive reads can also take several
//! buffers after a short read on a socket with recent bulk traffic. A receive armed for one buffer
//! (`Context::recv`) always reads one buffer; one armed for one read (the TLS stream's) reads like a continuing
//! receive and ends with the last buffer of that read.
//!
//! A send writes the parts of its request (one per buffer) in order: with `writev` while more than one part is
//! left, and with `write` when one is left ([`Socks::write`]). One request writes at most as many bytes in a round
//! as one receive may read, so a big send does not hold the thread while the peer keeps reading; the request then
//! ends with a partial `Sent`, as a blocked write does, and the handler sends the rest.

use crate::buf::{
    Buf, BufferStats, SendData, Sizes, MAX_BUFFER_SIZE, MIN_BUFFER_SIZE, RESERVED_BUFS,
};
use crate::engine::{Arm, BufferStore, Detach, Engine};
use crate::file::FileId;
use crate::handler::Completion;
use crate::poll::adaptive::{Window, Windows};
use crate::poll::listen::is_per_connection;
use crate::poll::pool::Pool;
use crate::poll::run::COMPLETION_BATCH;
use crate::slab::Slab;
use crate::sock::{
    buffer_borrowed, canceled, is_no_buffers, not_found, AttachError, Sock, SocketRef,
    MAX_SEND_BUFS,
};
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Interest, Registry};
use std::cell::{Ref, RefMut};
use std::collections::VecDeque;
use std::io::{self, ErrorKind, IoSlice, IoSliceMut, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::num::NonZeroU64;
use std::rc::Rc;
use std::time::{Duration, Instant};

// The maximum number of buffers one read fills: the upper bound of bytes read at once divided by the lower
// bound of the buffer size (`buf::Sizes`).
pub(crate) const MAX_READ_BUFS: usize = MAX_BUFFER_SIZE / MIN_BUFFER_SIZE;

const INTERESTS: Interest = Interest::READABLE.add(Interest::WRITABLE);

// Fail after the real OS operation, not before it: a rollback that just hands back the
// stream would leave a registration behind or a live socket without a working poller.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Fail {
    Register,
    Deregister,
    Cleanup,
    Restore,
}

#[cfg(test)]
thread_local! {
    pub(crate) static FAIL: std::cell::Cell<Option<Fail>> = const { std::cell::Cell::new(None) };
}

fn rollback_failed(error: io::Error, rollback: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("{error}; rollback failed: {rollback}"),
    )
}

// A failed deregistration need not have left both filters in place. The same source stays
// on the same registry. kqueue's EV_ADD also repairs an existing filter. On epoll a failed
// DEL can leave the watch in place: confirm its token and interests with MOD in that case.
fn restore(registry: &Registry, stream: &mut TcpStream, sock: Sock) -> io::Result<()> {
    #[cfg(test)]
    if FAIL.take() == Some(Fail::Restore) {
        return Err(io::Error::other("restore"));
    }
    let result = registry.register(stream, sock.token(), INTERESTS);
    #[cfg(target_os = "linux")]
    if matches!(&result, Err(e) if e.raw_os_error() == Some(libc::EEXIST)) {
        return registry.reregister(stream, sock.token(), INTERESTS);
    }
    result
}

// Accepted and newly connected sockets have no previous owner waiting for them.
fn discard(error: AttachError) -> io::Error {
    match error {
        AttachError::Rejected { error, .. } | AttachError::Closed(error) => error,
    }
}

/// One completion to deliver to the handler.
pub(crate) struct Finished {
    pub(crate) token: u64,
    pub(crate) completion: Completion,
    /// For a send completion, the socket and the parts of the send (the socket's vector, moved here). "Sending"
    /// is turned off for each part's buffer right before delivery, and the vector goes back to the socket.
    pub(crate) sent: Option<(Sock, Vec<Part>)>,
    /// For the completion of a write, a read, a sync, or a stat of a file, that file. Its pending mark is
    /// cleared right before delivery (`Files::ended`), as a socket's send is ended in `pop`.
    pub(crate) file: Option<FileId>,
}

struct Recv {
    token: u64,
    arm: Arm,
}

/// A send keeps its own cursor. The handler's vector, if present, is always the last part and stays intact.
pub(crate) enum Part {
    Buf { bid: u16, start: u32, end: u32 },
    Static(&'static [u8]),
    Owned { bytes: Vec<u8>, start: u32 },
}

impl Part {
    fn len(&self) -> usize {
        match self {
            Self::Buf { start, end, .. } => (end - start) as usize,
            Self::Static(bytes) => bytes.len(),
            Self::Owned { bytes, start } => bytes.len() - *start as usize,
        }
    }

    // The bytes of the part left to send. A buffer is borrowed only while the returned value lives.
    fn left<'a>(&'a self, pool: &'a Pool) -> Left<'a> {
        match self {
            Self::Buf { bid, start, end } => Left::Buf(Ref::map(pool.whole(*bid), |whole| {
                &whole[*start as usize..*end as usize]
            })),
            Self::Static(bytes) => Left::Slice(bytes),
            Self::Owned { bytes, start } => Left::Slice(&bytes[*start as usize..]),
        }
    }
}

/// The bytes of a part left to send, borrowed for one write.
enum Left<'a> {
    Buf(Ref<'a, [u8]>),
    Slice(&'a [u8]),
}

impl std::ops::Deref for Left<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Left::Buf(bytes) => bytes,
            Left::Slice(bytes) => bytes,
        }
    }
}

/// The send of a socket. The entry keeps it between sends. The vector of parts moves into the completion when
/// the result is queued and comes back, cleared, when that completion is delivered, so it keeps its capacity
/// from one send on the socket to the next.
#[derive(Default)]
struct Sending {
    token: u64,
    // The buffers of the request, in order.
    parts: Vec<Part>,
    // The first part not written whole. Empty parts are passed over.
    at: usize,
    // The bytes written so far, counted across the parts in order.
    written: usize,
    // A send is pending: from the request until its completion is delivered.
    pending: bool,
    // The result has been put in the completion queue. Until delivered, the send counts as pending.
    finished: bool,
}

impl Sending {
    // Counts `n` written bytes, and moves `at` past the parts written whole and past empty parts.
    fn advance(&mut self, mut n: usize) {
        self.written += n;
        while let Some(part) = self.parts.get_mut(self.at) {
            let len = part.len();
            if n < len {
                match part {
                    Part::Buf { start, .. } | Part::Owned { start, .. } => *start += n as u32,
                    Part::Static(bytes) => *bytes = &bytes[n..],
                }
                return;
            }
            n -= len;
            self.at += 1;
        }
    }

    // Move the vector into the result before the socket can close. The pool buffers stay marked until pop.
    fn finish(&mut self, sock: Sock, result: io::Result<usize>) -> Finished {
        self.finished = true;
        let mut parts = std::mem::take(&mut self.parts);
        let owned = match parts.last_mut() {
            Some(Part::Owned { bytes, .. }) => Some(std::mem::take(bytes)),
            _ => None,
        };
        Finished {
            token: self.token,
            completion: Completion::Sent(result, owned),
            sent: Some((sock, parts)),
            file: None,
        }
    }
}

struct Entry {
    stream: TcpStream,
    readable: bool,
    writable: bool,
    read_closed: bool,
    // In the read queue (`reads`), only once.
    queued: bool,
    // The place in the wait queue (`waiting`), `None` when not in it. A waiting socket is not put in the read
    // queue.
    waiting: Option<Link>,
    // The previous read filled the buffer it took. The next read fills several buffers.
    full: bool,
    // The token of a connect waiting to be established.
    connect: Option<u64>,
    recv: Option<Recv>,
    send: Sending,
}

impl Entry {
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn read_armed(&self, token: u64) -> bool {
        self.recv
            .as_ref()
            .is_some_and(|recv| recv.arm == Arm::Read && recv.token == token)
    }

    // Claims one place in the read queue. A socket waiting for a buffer already has a place of its own.
    fn queue_read(&mut self) -> bool {
        if self.recv.is_some() && self.readable && !self.queued && self.waiting.is_none() {
            self.queued = true;
            return true;
        }
        false
    }
}

impl Waiter for Entry {
    fn link(&mut self) -> &mut Option<Link> {
        &mut self.waiting
    }
}

/// A socket's place in the wait queue: the sockets before and after it.
struct Link {
    prev: Option<Sock>,
    next: Option<Sock>,
    // The queue start stays fixed even when its head changes. Store nanoseconds from that start
    // plus one so Option<Link> can use zero for None without growing every socket's entry.
    offset: NonZeroU64,
}

/// A value of the socket table that can be in the wait queue: its place there, `None` when not in it.
trait Waiter {
    fn link(&mut self) -> &mut Option<Link>;
}

/// The sockets whose receive waits for buffers, in the order they started waiting: a doubly linked list through
/// the values of the socket table, as in HAProxy's buffer wait list (`b_requeue`, `_b_dequeue`). Every socket in
/// it is live: it is taken out before its entry leaves the table.
#[derive(Default)]
struct WaitList {
    head: Option<Sock>,
    tail: Option<Sock>,
    len: usize,
    since: Option<Instant>,
}

impl WaitList {
    fn joined(&self, link: &Link) -> Instant {
        self.since.expect("a queued socket has a queue start")
            + Duration::from_nanos(link.offset.get() - 1)
    }

    fn link<T: Waiter>(table: &mut Slab<T>, sock: Sock) -> &mut Option<Link> {
        table
            .get_mut(sock.key())
            .expect("a waiting socket is live")
            .link()
    }

    // The place of a socket known to be in the queue.
    fn linked<T: Waiter>(table: &mut Slab<T>, sock: Sock) -> &mut Link {
        Self::link(table, sock)
            .as_mut()
            .expect("a neighbor in the wait queue is linked")
    }

    /// Puts the live socket `sock`, not in the queue, at the back.
    fn push_back<T: Waiter>(&mut self, table: &mut Slab<T>, sock: Sock, now: Instant) {
        let link = Self::link(table, sock);
        assert!(link.is_none(), "the socket is already waiting");
        let start = *self.since.get_or_insert(now);
        let nanos = now.saturating_duration_since(start).as_nanos();
        *link = Some(Link {
            prev: self.tail,
            next: None,
            offset: NonZeroU64::new(u64::try_from(nanos + 1).unwrap_or(u64::MAX)).unwrap(),
        });
        match self.tail {
            Some(tail) => Self::linked(table, tail).next = Some(sock),
            None => self.head = Some(sock),
        }
        self.tail = Some(sock);
        self.len += 1;
    }

    /// Takes out the socket at the front.
    fn pop_front<T: Waiter>(&mut self, table: &mut Slab<T>) -> Option<Sock> {
        let head = self.head?;
        self.remove(table, head);
        Some(head)
    }

    /// Takes the live socket `sock` out if it is in the queue.
    fn remove<T: Waiter>(&mut self, table: &mut Slab<T>, sock: Sock) {
        let Some(Link { prev, next, .. }) = Self::link(table, sock).take() else {
            return;
        };
        match prev {
            Some(prev) => Self::linked(table, prev).next = next,
            None => self.head = next,
        }
        match next {
            Some(next) => Self::linked(table, next).prev = prev,
            None => self.tail = prev,
        }
        self.len -= 1;
        if self.len == 0 {
            self.since = None;
        }
    }
}

// Puts a completion without a send in the queue `finished`.
fn push(finished: &mut VecDeque<Finished>, token: u64, completion: Completion) {
    finished.push_back(Finished {
        token,
        completion,
        sent: None,
        file: None,
    });
}

// The bytes one send request writes in one round: as many as one receive reads in one round (`read_one` fills
// `read_bufs` buffers), and at least two buffers, so that a TLS record of a full buffer and its header and tag goes
// out in one write. Without the limit, a `send_vectored` of up to `MAX_SEND_BUFS` buffers (16 MiB) or a
// static slice of up to `u32::MAX` bytes would keep writing while the peer reads, delaying timers, messages, and
// the other sockets. A send that uses up the budget ends with a partial `Sent`, as after a blocked write.
//
// The budget is per request, not per socket: a handler that sends the rest again from each `Sent` writes again in
// the same round, bounded like any other work by the completions a round delivers. A per-socket budget held such
// a send back to the next round and cost about 5 % of a relay's throughput (`bench_relay`, 16 KiB buffers).
fn send_budget(sizes: &Sizes) -> usize {
    (sizes.read_bufs * sizes.buffer).max(2 * sizes.buffer)
}

/// The state of one round's reading ([`Socks::begin_reads`]).
pub(crate) struct Reads {
    // The sockets of the read queue left to read in this round.
    queued: usize,
    // How many were behind the promoted sockets at the start of the round.
    ordinary: usize,
    // Buffers left in the round's allowance for reads that returned more than one buffer.
    bulk_left: usize,
    // The round before was cut: this round reads whatever waits, up to a round's worth of completions of its own.
    allowed: bool,
    // The completions this round's reads have made.
    made: usize,
    // The sockets of the wait queue have been read (or no buffer is free for them).
    waiting_done: bool,
    // Reading stopped at the round's limit with sockets left to read.
    cut: bool,
    // A socket was read.
    read: bool,
    // The last read filled the buffers it took: the socket carries bulk data.
    pub(crate) full: bool,
}

impl Reads {
    fn record(&mut self, made: usize, full: bool) {
        self.made += made;
        if made > 1 {
            self.bulk_left = self.bulk_left.saturating_sub(made);
        }
        self.full = full;
        self.read = true;
    }
}

pub(crate) struct Socks {
    #[cfg(feature = "loop-profile")]
    pub(super) profile: crate::LoopProfile,
    registry: Registry,
    table: Slab<Entry>,
    windows: Windows,
    pool: Rc<Pool>,
    // Completions to deliver. They are delivered in the order they were put in.
    finished: VecDeque<Finished>,
    // Sockets queued while reading go behind the sockets the round started with.
    reads: VecDeque<Sock>,
    // After a round of bulk reads, new read events may go in front of the backlog. Count that prefix even
    // across rounds: no more sockets may jump the queue until a socket behind the prefix gets its turn.
    promoted: usize,
    prefer_short: bool,
    // Sockets whose receive waits for buffers, in the order they started waiting.
    waiting: WaitList,
    // request_turn was called.
    turn: bool,
    // The bytes one send request writes in one round ([`send_budget`]).
    budget: usize,
    // The last round's reading stopped because a round's worth of completions waited, with sockets left to read.
    // This round reads them whatever waits, so that completions a handler keeps making cannot shut reading out.
    reads_cut: bool,
}

impl Socks {
    pub(crate) fn new(registry: Registry, pool: Rc<Pool>, policy: crate::ReadPolicy) -> Socks {
        let budget = send_budget(&pool.sizes());
        Socks {
            #[cfg(feature = "loop-profile")]
            profile: crate::LoopProfile::default(),
            registry,
            table: Slab::new(),
            windows: Windows::new(policy, pool.sizes()),
            pool,
            finished: VecDeque::new(),
            reads: VecDeque::new(),
            promoted: 0,
            prefer_short: false,
            waiting: WaitList::default(),
            turn: false,
            budget,
            reads_cut: false,
        }
    }

    /// Whether the next round must run without waiting: completions to deliver or sockets to read remain, receives
    /// wait while more than [`RESERVED_BUFS`] buffers are free, or a turn was requested.
    pub(crate) fn busy(&self) -> bool {
        self.turn
            || !self.finished.is_empty()
            || !self.reads.is_empty()
            || (self.waiting.len > 0 && self.pool.free() > RESERVED_BUFS)
    }

    /// Takes out the turn requested in the last round.
    pub(crate) fn take_turn(&mut self) -> bool {
        std::mem::take(&mut self.turn)
    }

    /// How many completions wait to be delivered.
    pub(crate) fn waiting_completions(&self) -> usize {
        self.finished.len()
    }

    fn push(&mut self, token: u64, completion: Completion) {
        push(&mut self.finished, token, completion);
    }

    /// Queues the completion of a file request in the same queue as the completions of socket requests, so that
    /// delivery order, the per-round limit, and the `busy` rule work the same for both. `file` is the file whose
    /// pending request this completion ends, if any.
    pub(crate) fn finish(&mut self, token: u64, completion: Completion, file: Option<FileId>) {
        self.finished.push_back(Finished {
            token,
            completion,
            sent: None,
            file,
        });
    }

    /// Takes out one completion to deliver. For a send completion, turns off "sending" for each buffer of the
    /// send, ends the socket's send, and gives the cleared vector of parts back to the socket.
    pub(crate) fn pop(&mut self) -> Option<Finished> {
        let mut finished = self.finished.pop_front()?;
        if let Some((sock, mut parts)) = finished.sent.take() {
            for part in &parts {
                if let Part::Buf { bid, .. } = part {
                    self.pool.end_send(*bid);
                }
            }
            if let Some(entry) = self.table.get_mut(sock.key()) {
                parts.clear();
                entry.send.parts = parts;
                entry.send.pending = false;
            }
        }
        Some(finished)
    }

    // Puts the socket in the table and registers it for read and write edges. `readable` and `writable` tell
    // whether reading and writing count as worth trying from the start.
    fn insert(
        &mut self,
        stream: TcpStream,
        readable: bool,
        writable: bool,
        connect: Option<u64>,
    ) -> Result<Sock, AttachError> {
        let key = self.table.insert(Entry {
            stream,
            readable,
            writable,
            read_closed: false,
            queued: false,
            waiting: None,
            full: false,
            connect,
            recv: None,
            send: Sending::default(),
        });
        self.windows.insert(key);
        let sock = Sock::from_key(key);
        let entry = self.table.get_mut(key).expect("just inserted");
        let result = self
            .registry
            .register(&mut entry.stream, sock.token(), INTERESTS);
        // kqueue installs read and write filters separately. Remove both before returning
        // the fd. epoll ADD is atomic; on Windows mio drops its internal state on error.
        // A clone can keep the watch of a closed, recycled fd alive on this same epoll.
        // The current owner of the fd can remove it; no other live slot can own that fd.
        #[cfg(target_os = "linux")]
        let cleanup = matches!(&result, Err(e) if e.raw_os_error() == Some(libc::EEXIST));
        #[cfg(not(target_os = "linux"))]
        let cleanup = !cfg!(windows);
        #[cfg(test)]
        let (result, cleanup) =
            if result.is_ok() && matches!(FAIL.get(), Some(Fail::Register | Fail::Cleanup)) {
                (Err(io::Error::other("register")), true)
            } else {
                (result, cleanup)
            };
        let Err(error) = result else { return Ok(sock) };
        let mut stream = self.table.remove(key).expect("just inserted").stream;
        if cleanup {
            #[cfg(test)]
            if FAIL.take() == Some(Fail::Cleanup) {
                return Err(AttachError::Closed(rollback_failed(
                    error,
                    io::Error::other("cleanup"),
                )));
            }
            if let Err(rollback) = self.registry.deregister(&mut stream) {
                return Err(AttachError::Closed(rollback_failed(error, rollback)));
            }
        }
        Err(AttachError::Rejected {
            error,
            stream: stream.into(),
        })
    }

    /// Adds an accepted connection and turns on `TCP_NODELAY`. Writing counts as worth trying. Reading does not,
    /// except on Windows: in many protocols the server speaks first, so a first read would only find nothing,
    /// and registering the socket brings a read event for bytes that came before it (epoll and kqueue report a
    /// state that already holds). On Windows `mio` emulates the events, and reading counts as worth trying.
    ///
    /// `Ok(None)` is a connection that is dead already and is dropped: macOS refuses socket options on a
    /// connection the peer reset before it was accepted (`EINVAL`), and the reset waits as the socket's pending
    /// error. Only that pending error is judged ([`is_per_connection`]). A failure of the option itself (`EPERM`
    /// from a security policy, say) leaves no pending error, would hit every connection, and is always returned;
    /// a pending error that is not limited to one connection is returned in place of the option's.
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> io::Result<Option<Sock>> {
        if let Err(error) = stream.set_nodelay(true) {
            return match stream.take_error() {
                Ok(Some(pending)) if is_per_connection(&pending) => Ok(None),
                Ok(Some(pending)) => Err(pending),
                Ok(None) | Err(_) => Err(error),
            };
        }
        self.insert(stream, cfg!(windows), true, None)
            .map(Some)
            .map_err(discard)
    }

    /// Sets the flags from a readiness event on the socket, and advances the waiting requests (connect, send,
    /// receive).
    pub(crate) fn event(&mut self, event: &Event) {
        let sock = Sock::from_token(event.token());
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return;
        };
        let failed = event.is_error();
        entry.read_closed |= event.is_read_closed();
        entry.readable |= event.is_readable() || event.is_read_closed() || failed;
        entry.writable |= event.is_writable() || event.is_write_closed() || failed;
        if !entry.writable {
            return self.queue_read(sock);
        }
        if let Some(token) = entry.connect {
            // Checks whether the connection is established. After a write event, if `take_error` returns an
            // error it failed, and if `peer_addr` returns `NotConnected` it is not established yet (a spurious
            // event). In that case it waits for the next write event. On Windows, `peer_addr` of a socket still
            // connecting returns an address without error, so asking before the write event would wrongly see it
            // as established.
            let result = match entry.stream.take_error() {
                Ok(Some(error)) | Err(error) => Err(error),
                // Turns on `TCP_NODELAY` after connecting (see `connect`).
                Ok(None) => entry
                    .stream
                    .peer_addr()
                    .and_then(|_| entry.stream.set_nodelay(true)),
            };
            match result {
                Err(error) if error.kind() == ErrorKind::NotConnected => {
                    entry.writable = false;
                }
                result => {
                    entry.connect = None;
                    self.push(token, Completion::Done(result));
                }
            }
        }
        let entry = self.table.get(sock.key()).expect("live socket");
        if entry.writable && entry.send.pending && !entry.send.finished {
            profile!(self, writes, self.write(sock));
        }
        self.queue_read(sock);
    }

    // Only events can move a socket ahead of bulk traffic, never a continuing or rearmed receive. Leave
    // at least half a delivery batch for other work when the promoted sockets return one buffer each.
    fn queue_read(&mut self, sock: Sock) {
        if let Some(entry) = self.table.get_mut(sock.key()) {
            if !entry.queue_read() {
                return;
            }
            if self.prefer_short && !entry.full && self.promoted < COMPLETION_BATCH / 2 {
                self.reads.push_front(sock);
                self.promoted += 1;
            } else {
                self.reads.push_back(sock);
            }
        }
    }

    // Writes the pending send until it blocks or uses up its budget ([`send_budget`]): with `write_vectored` while
    // more than one part is left, and with `write` when one is left. If even one byte was written or an error
    // occurred, queues the result, with the parts moved into it. An error after bytes were written reports those
    // bytes, except a lack of the OS's buffer memory: a write failing with it may have handed bytes to TCP without
    // counting them (`Context::send`), so no count would be right and the error is reported.
    fn write(&mut self, sock: Sock) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let send = &mut entry.send;
        // A request is written only while it has written nothing: one that writes any bytes ends in that call.
        debug_assert_eq!(send.written, 0);
        let result = loop {
            // Nothing left to write ends the request, so an empty send ends at once.
            if send.at == send.parts.len() {
                break Some(Ok(()));
            }
            let room = self.budget - send.written;
            if room == 0 {
                break None;
            }
            let wrote = match &send.parts[send.at..] {
                [] => unreachable!("checked above"),
                // A write a test changes (`run::WRITE_FAULTS`): `Some(n)` writes only the first `n` bytes left in
                // the current part, `None` fails with the OS's lack of buffer memory without writing.
                #[cfg(test)]
                [part, ..]
                    if super::run::WRITE_FAULTS.with(|faults| !faults.borrow().is_empty()) =>
                {
                    match super::run::WRITE_FAULTS
                        .with(|faults| faults.borrow_mut().pop_front().unwrap())
                    {
                        Some(n) => (&entry.stream).write(&part.left(&self.pool)[..n]),
                        None => Err(crate::sock::no_buffers()),
                    }
                }
                [part] => {
                    let left = part.left(&self.pool);
                    (&entry.stream).write(&left[..left.len().min(room)])
                }
                left => {
                    // Each buffer is borrowed separately. The borrow lives only during the write. Empty parts
                    // are left out, and so is the rest of the request past this round's budget.
                    let mut storage: [Option<Left<'_>>; MAX_SEND_BUFS] =
                        std::array::from_fn(|_| None);
                    let mut slices: [IoSlice<'_>; MAX_SEND_BUFS] =
                        std::array::from_fn(|_| IoSlice::new(&[]));
                    let mut count = 0;
                    let mut room = room;
                    let parts = left.iter().filter(|part| part.len() != 0);
                    for ((held, slice), part) in storage.iter_mut().zip(&mut slices).zip(parts) {
                        if room == 0 {
                            break;
                        }
                        let held = held.insert(part.left(&self.pool));
                        let len = held.len().min(room);
                        *slice = IoSlice::new(&held[..len]);
                        room -= len;
                        count += 1;
                    }
                    (&entry.stream).write_vectored(&slices[..count])
                }
            };
            match wrote {
                Ok(0) => break Some(Err(ErrorKind::WriteZero.into())),
                Ok(n) => send.advance(n),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    entry.writable = false;
                    break None;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => break Some(Err(error)),
            }
        };
        let written = send.written;
        let result = match result {
            // Blocked, but if something was written before, reports that much. Otherwise waits for a write event.
            None if written == 0 => return,
            None | Some(Ok(())) => Ok(written),
            Some(Err(error)) if written > 0 && !is_no_buffers(&error) => Ok(written),
            Some(Err(error)) => Err(error),
        };
        self.finished.push_back(send.finish(sock, result));
    }

    // Starts a send of `bufs`, in order: each buffer becomes sending and becomes a part of the socket's send. A
    // send of a buffer whose empty space the handler still borrows (`Buffers::spare`) does not start, since the
    // bytes written through that borrow before the write would go out instead of those given: it ends with
    // `ResourceBusy`, and no buffer becomes sending.
    fn start_send(
        &mut self,
        sock: Sock,
        bufs: &[Buf],
        owned: Option<(Vec<u8>, usize)>,
        token: u64,
    ) {
        self.start_parts(sock, token, owned, |parts, pool| {
            if bufs.iter().any(|buf| pool.borrowed_mut(buf.bid)) {
                return Err(buffer_borrowed());
            }
            for buf in bufs {
                pool.start_send(buf.bid, buf.end);
                parts.push(Part::Buf {
                    bid: buf.bid,
                    start: buf.start,
                    end: buf.end,
                });
            }
            Ok(())
        });
    }

    // Starts a send of the parts `add` puts in the socket's (empty) vector of parts. `add` is not called for a
    // dead number; an error from it ends the request with that error, and it must then have added nothing.
    fn start_parts(
        &mut self,
        sock: Sock,
        token: u64,
        owned: Option<(Vec<u8>, usize)>,
        add: impl FnOnce(&mut Vec<Part>, &Pool) -> io::Result<()>,
    ) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(
                token,
                Completion::Sent(Err(not_found()), owned.map(|v| v.0)),
            );
        };
        let send = &mut entry.send;
        assert!(!send.pending, "a send is already pending on this socket");
        if let Err(error) = add(&mut send.parts, &self.pool) {
            return self.push(token, Completion::Sent(Err(error), owned.map(|v| v.0)));
        }
        if let Some((bytes, offset)) = owned {
            send.parts.push(Part::Owned {
                bytes,
                start: offset as u32,
            });
        }
        send.token = token;
        send.at = 0;
        send.written = 0;
        send.pending = true;
        send.finished = false;
        // Passes over empty parts at the front.
        send.advance(0);
        // A request whose parts are all empty (an empty `Buf` or static slice) has nothing to write, so it ends
        // now even when the socket is not writable: waiting for a write event would hold the socket's next send
        // and its `shutdown_write` until the peer reads.
        let empty = send.at == send.parts.len();
        if entry.writable || empty {
            profile!(self, writes, self.write(sock));
        }
    }

    /// This round's receiving. First the sockets at the front of the wait queue are read, in order, while more
    /// than [`RESERVED_BUFS`] buffers are free. Then each socket that was in the read queue when the round started
    /// is read at most once (up to `read_size` according to the read policy), or goes to the back of the
    /// wait queue if no more than `RESERVED_BUFS` buffers are free. Sockets are left waiting only then (or when
    /// the round is full), so a socket never reads ahead of waiting ones. A socket queued during the round (read
    /// from the wait queue here, or a receive that continues) goes behind the sockets not read yet, so it is read
    /// in a later round.
    ///
    /// After two full reads' worth of multi-buffer receives, poll again so newly ready sockets need not
    /// wait for every bulk connection. Finish the current read even if it crosses the limit. Single-buffer
    /// reads do not count against it: a burst of small requests can use the whole completion batch.
    ///
    /// Reading also stops once a round's worth of completions ([`COMPLETION_BATCH`]) waits to be delivered: the
    /// sockets not read stay at the front of the queue, in order, for the next round. Otherwise reads would
    /// outrun delivery, and the completions waiting for delivery would hold every buffer of the pool.
    ///
    /// A round that stopped so is followed by one that reads up to a round's worth of new completions whatever
    /// waits already: completions the handler makes on the spot, file results, or accepted connections could
    /// otherwise keep a round's worth waiting round after round and shut reading out for good. That round counts
    /// only the completions its own reads make, whatever is delivered between them, so it is bounded like any
    /// other. It does not hand the allowance on: the round after it reads only while less than a round's worth
    /// waits, so what the allowance added is delivered before more is read. (Handing it on let the completions
    /// waiting grow by a round's worth every round until they held the whole pool, with many sockets in bulk.)
    /// If that round reads nothing because no buffer is free, the next round keeps the same allowance.
    ///
    /// The reading is done one socket at a time ([`read_next`](Socks::read_next)). After a read that filled its
    /// buffers the loop delivers the completions that wait, while the round has deliveries left: a handler that
    /// forwards bulk data then sends it right after the read, while the bytes are still in the cache. Reading
    /// every socket first and sending afterwards cost 15–25 % more CPU per byte in bulk transfer. After a read
    /// that did not fill its buffer the loop reads on, and what was read is delivered together: with small
    /// requests that keeps the peers' answers together and was 2–3 % faster in a closed-loop echo.
    pub(crate) fn begin_reads(&mut self) -> Reads {
        Reads {
            // Only these are this round's; the ones queued during the round go behind them.
            queued: self.reads.len(),
            ordinary: self.reads.len() - self.promoted,
            bulk_left: 2 * self.pool.sizes().read_bufs,
            allowed: self.reads_cut,
            made: 0,
            waiting_done: false,
            cut: false,
            read: false,
            full: false,
        }
    }

    /// Reads the next socket of the round `reads` and returns `true`, or returns `false` when the round's reading
    /// is over. `reads.full` then tells whether the read filled the buffers it took. The loop may deliver
    /// completions between the reads ([`begin_reads`](Socks::begin_reads)), so the handler may have changed any
    /// socket since the last call: one closed or with its receive taken back is passed over.
    pub(crate) fn read_next(&mut self, reads: &mut Reads) -> bool {
        if reads.bulk_left == 0 {
            // Both limits can be reached by the same read. Keep the next round's allowance in that case.
            reads.cut = self.reads_full(reads) && (reads.queued > 0 || self.waiting.len > 0);
            return false;
        }
        loop {
            if !reads.waiting_done {
                if self.pool.free() <= RESERVED_BUFS {
                    reads.waiting_done = true;
                    continue;
                }
                if self.reads_full(reads) {
                    reads.cut = self.waiting.len > 0;
                    reads.waiting_done = true;
                    continue;
                }
                let Some(sock) = self.waiting.pop_front(&mut self.table) else {
                    reads.waiting_done = true;
                    continue;
                };
                let entry = self
                    .table
                    .get_mut(sock.key())
                    .expect("a waiting socket is live");
                // A socket waits only with a receive armed and worth trying to read, and only a read clears
                // either.
                let before = self.finished.len();
                Self::read_one(
                    entry,
                    &self.pool,
                    &mut self.finished,
                    self.windows.get(sock.key()),
                );
                reads.record(self.finished.len() - before, entry.full);
                if entry.queue_read() {
                    self.reads.push_back(sock);
                }
                return true;
            }
            if reads.queued == 0 {
                return false;
            }
            if self.reads_full(reads) {
                // The rest keep their `queued` flag and stay in front of the sockets read in this round.
                reads.cut = true;
                return false;
            }
            reads.queued -= 1;
            let Some(sock) = self.reads.pop_front() else {
                return false;
            };
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            entry.queued = false;
            if entry.recv.is_none() || !entry.readable {
                continue;
            }
            // Sockets still wait only when no more than the reserve is free (or the round is full, ended above), so
            // this socket goes behind them whenever any wait.
            if self.pool.free() <= RESERVED_BUFS {
                // Read the clock only on entry to the buffer wait queue, not on ordinary reads.
                self.waiting
                    .push_back(&mut self.table, sock, Instant::now());
                self.pool.recv_bufs().defer();
                continue;
            }
            let before = self.finished.len();
            Self::read_one(
                entry,
                &self.pool,
                &mut self.finished,
                self.windows.get(sock.key()),
            );
            reads.record(self.finished.len() - before, entry.full);
            if entry.queue_read() {
                self.reads.push_back(sock);
            }
            return true;
        }
    }

    // Whether the round's reading must stop: with the allowance once its own reads have made a round's worth of
    // completions, whatever was delivered meanwhile; otherwise while a round's worth waits.
    fn reads_full(&self, reads: &Reads) -> bool {
        if reads.allowed {
            reads.made >= COMPLETION_BATCH
        } else {
            self.finished.len() >= COMPLETION_BATCH
        }
    }

    /// Ends the round's reading.
    pub(crate) fn end_reads(&mut self, reads: Reads) {
        // Only the front of the original queue was consumed. If even one ordinary socket was taken,
        // the whole promoted prefix is gone. A cut in the prefix carries its remainder into the next round.
        self.promoted = reads.queued.saturating_sub(reads.ordinary);
        self.prefer_short =
            reads.bulk_left == 0 && reads.queued < reads.ordinary && !self.reads.is_empty();
        // A round with the allowance that read nothing because no buffer was free keeps it: otherwise rounds that
        // alternate between too many waiting completions and no free buffer would never read.
        let starved = !reads.read && (self.waiting.len > 0 || !self.reads.is_empty());
        // A round that used the allowance does not hand it on ([`begin_reads`](Socks::begin_reads)).
        self.reads_cut = (reads.cut && !reads.allowed) || (self.reads_cut && starved);
    }

    /// The whole of a round's reading with nothing delivered in between.
    #[cfg(test)]
    pub(crate) fn read_round(&mut self) {
        let mut reads = self.begin_reads();
        while self.read_next(&mut reads) {}
        self.end_reads(reads);
    }

    /// Reads the socket of `entry` once, and puts the completions in `finished`. More than [`RESERVED_BUFS`]
    /// buffers must be free.
    ///
    /// The read policy chooses the target for a continuing receive and for a receive of one read. A receive of
    /// one buffer always uses one buffer and neither consults nor trains the adaptive policy.
    fn read_one(
        entry: &mut Entry,
        pool: &Pool,
        finished: &mut VecDeque<Finished>,
        window: Option<&mut Window>,
    ) {
        let sizes = pool.sizes();
        let one = entry.recv.as_ref().expect("pending receive").arm == Arm::Buffer;
        let mut window = window.filter(|_| !one);
        let target = if let Some(w) = &mut window {
            w.target(sizes)
        } else if entry.full && !one {
            sizes.read_bufs
        } else {
            1
        };
        let want = target.min(pool.free() - RESERVED_BUFS);
        let finish = |entry: &mut Entry, bids: &[u16], read: io::Result<usize>| {
            if let Some(w) = window {
                w.record(&read, want * sizes.buffer, want < target);
            }
            Self::received(entry, pool, finished, bids, sizes.buffer, read);
        };
        let first = pool.take().expect("a free buffer above the reserve");
        if want == 1 {
            // The borrow of the buffer lives only during the read.
            let read = (&entry.stream).read(&mut pool.whole_mut(first));
            return finish(entry, &[first], read);
        }
        let mut bids = [0u16; MAX_READ_BUFS];
        bids[0] = first;
        for bid in &mut bids[1..want] {
            *bid = pool.take().expect("counted free buffer");
        }
        let bids = &bids[..want];
        let read = {
            // Each buffer is borrowed separately. The borrow lives only during the read.
            let mut storage: [Option<RefMut<'_, [u8]>>; MAX_READ_BUFS] =
                std::array::from_fn(|_| None);
            let mut slices: [IoSliceMut<'_>; MAX_READ_BUFS] =
                std::array::from_fn(|_| IoSliceMut::new(&mut []));
            for ((held, slice), &bid) in storage.iter_mut().zip(&mut slices).zip(bids) {
                *slice = IoSliceMut::new(held.insert(pool.whole_mut(bid)));
            }
            (&entry.stream).read_vectored(&mut slices[..want])
        };
        finish(entry, bids, read);
    }

    /// Turns the result `read` of one read into the buffers `bids` (each `buffer` bytes) into completions in
    /// `finished`, and updates the socket's flags. A receive completion is queued for each received buffer in
    /// order, up to the last buffer if it is not full. Unused buffers are returned to the pool.
    fn received(
        entry: &mut Entry,
        pool: &Pool,
        finished: &mut VecDeque<Finished>,
        bids: &[u16],
        buffer: usize,
        read: io::Result<usize>,
    ) {
        let want = bids.len();
        let total = want * buffer;
        #[cfg(test)]
        super::run::READS.with(|reads| {
            reads
                .borrow_mut()
                .push((want, *read.as_ref().unwrap_or(&0)))
        });
        match read {
            Ok(0) => {
                entry.full = false;
                for &bid in bids {
                    pool.unused(bid);
                }
                let recv = entry.recv.take().expect("pending receive");
                push(finished, recv.token, Completion::Recv(Ok(None), false));
            }
            Ok(n) => {
                // A short read means the socket is empty. But if the peer has finished sending, the next read
                // must report EOF, so the flag is kept. On Windows `mio` turns events back on only after
                // `WouldBlock`, so the flag is kept even after a short read and cleared at the next read's
                // `WouldBlock`.
                if n < total && !entry.read_closed && !cfg!(windows) {
                    entry.readable = false;
                }
                entry.full = n == total;
                let recv = entry.recv.as_ref().expect("pending receive");
                let (token, arm) = (recv.token, recv.arm);
                if arm != Arm::Continuing {
                    entry.recv.take();
                }
                for (at, &bid) in bids.iter().enumerate() {
                    let start = at * buffer;
                    if start < n {
                        let len = (n - start).min(buffer);
                        let buf = Buf::new(bid, len, buffer);
                        pool.recv_bufs().received(bid);
                        let more = match arm {
                            Arm::Continuing => true,
                            Arm::Buffer => false,
                            // The last buffer the read filled ends the receive.
                            #[cfg(any(feature = "rustls", feature = "openssl"))]
                            Arm::Read => start + buffer < n,
                        };
                        push(finished, token, Completion::Recv(Ok(Some(buf)), more));
                    } else {
                        pool.unused(bid);
                    }
                }
            }
            Err(error) => {
                entry.full = false;
                for &bid in bids {
                    pool.unused(bid);
                }
                match error.kind() {
                    ErrorKind::WouldBlock => entry.readable = false,
                    ErrorKind::Interrupted => {}
                    _ => {
                        let recv = entry.recv.take().expect("pending receive");
                        push(finished, recv.token, Completion::Recv(Err(error), false));
                    }
                }
            }
        }
    }
}

impl Engine for Socks {
    /// `TCP_NODELAY` is turned on after the connection is established. On macOS, when a loopback connection was
    /// refused on the spot, the `setsockopt` that tried to turn it on before connecting failed with `EINVAL`, so
    /// the refusal looked like a different error.
    fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool) {
        let started = TcpStream::connect(addr);
        match started.and_then(|stream| {
            self.insert(stream, false, false, Some(token))
                .map_err(discard)
        }) {
            Ok(sock) => (sock, true),
            Err(error) => {
                self.push(token, Completion::Done(Err(error)));
                (Sock::DEAD, false)
            }
        }
    }

    fn attach(&mut self, stream: std::net::TcpStream, switch: bool) -> Result<Sock, AttachError> {
        if switch {
            if let Err(error) = stream.set_nonblocking(true) {
                return Err(AttachError::Rejected { error, stream });
            }
        }
        self.insert(TcpStream::from_std(stream), true, true, None)
    }

    fn detach(&mut self, sock: Sock, read: Option<u64>) -> Detach {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return Detach::Dead;
        };
        // An armed TLS read has not produced any completions yet. Keep it and its place in the
        // buffer queue until the socket actually leaves: a failed move must not restart its wait.
        let ready = match read {
            None => entry.recv.is_none(),
            #[cfg(any(feature = "rustls", feature = "openssl"))]
            Some(token) => entry.read_armed(token),
            #[cfg(not(any(feature = "rustls", feature = "openssl")))]
            Some(_) => false,
        };
        if !ready || entry.send.pending || entry.connect.is_some() {
            return Detach::Busy;
        }
        let result = self.registry.deregister(&mut entry.stream);
        #[cfg(test)]
        let result =
            if result.is_ok() && matches!(FAIL.get(), Some(Fail::Deregister | Fail::Restore)) {
                Err(io::Error::other("deregister"))
            } else {
                result
            };
        if let Err(error) = result {
            if let Err(rollback) = restore(&self.registry, &mut entry.stream, sock) {
                self.waiting.remove(&mut self.table, sock);
                self.table.remove(sock.key());
                return Detach::Closed(rollback_failed(error, rollback));
            }
            // Do not rely on an edge that could have arrived while the filters were missing.
            entry.readable = true;
            entry.writable = true;
            if entry.queue_read() {
                self.reads.push_back(sock);
            }
            return Detach::Retained(error);
        }
        self.waiting.remove(&mut self.table, sock);
        let entry = self.table.remove(sock.key()).expect("live socket");
        Detach::Detached(entry.stream.into())
    }

    fn recv(&mut self, sock: Sock, token: u64, arm: Arm) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Recv(Err(not_found()), false));
        };
        assert!(
            entry.recv.is_none(),
            "a receive is already pending on this socket"
        );
        entry.recv = Some(Recv { token, arm });
        if entry.readable && !entry.queued {
            entry.queued = true;
            self.reads.push_back(sock);
        }
    }

    fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        match entry.recv.take() {
            Some(recv) => {
                self.waiting.remove(&mut self.table, sock);
                self.push(recv.token, Completion::Recv(Err(canceled()), false));
                self.push(token, Completion::Done(Ok(())));
            }
            None => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                self.push(token, Completion::Done(Err(none)));
            }
        }
    }

    // The errors carry only their kind, so building them allocates nothing. A socket left in the read queue is
    // passed over there, as after `cancel_recv`.
    fn disarm_recv(&mut self, sock: Sock) -> io::Result<()> {
        let entry = self.table.get_mut(sock.key()).ok_or(ErrorKind::NotFound)?;
        match &entry.recv {
            None => Err(ErrorKind::NotFound.into()),
            Some(recv) if recv.arm == Arm::Continuing => Err(ErrorKind::InvalidInput.into()),
            Some(_) => {
                entry.recv = None;
                self.waiting.remove(&mut self.table, sock);
                Ok(())
            }
        }
    }

    fn finish_recv(&mut self, sock: Sock, token: u64) -> bool {
        // A queued buffer carries a user token, not a unique receive ID.
        if !self.finished.is_empty() {
            return false;
        }
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return false;
        };
        if entry.readable
            || entry.read_closed
            || entry.queued
            || entry.waiting.is_some()
            || entry.full
            || entry.send.pending
            || entry.connect.is_some()
        {
            return false;
        }
        entry
            .recv
            .take_if(|r| r.arm == Arm::Continuing && r.token == token)
            .is_some()
    }

    fn send(&mut self, sock: Sock, data: SendData<'_>, token: u64) {
        match data {
            SendData::Buffer(buf) => self.start_send(sock, std::slice::from_ref(buf), None, token),
            SendData::Static(bytes) => {
                assert!(
                    bytes.len() <= u32::MAX as usize,
                    "send takes at most u32::MAX static bytes"
                );
                self.start_parts(sock, token, None, |parts, _pool| {
                    parts.push(Part::Static(bytes));
                    Ok(())
                });
            }
        }
    }

    fn send_vectored(
        &mut self,
        sock: Sock,
        bufs: &[Buf],
        owned: Option<(Vec<u8>, usize)>,
        token: u64,
    ) {
        let count = bufs.len() + usize::from(owned.is_some());
        assert!(count > 0, "send_vectored needs at least one buffer");
        assert!(
            count <= MAX_SEND_BUFS,
            "send_vectored takes at most {MAX_SEND_BUFS} buffers, got {count}"
        );
        if let Some((bytes, offset)) = &owned {
            assert!(*offset <= bytes.len(), "send_vectored offset past the end");
            assert!(
                bytes.len() <= u32::MAX as usize,
                "send_vectored vector too long"
            );
        }
        self.start_send(sock, bufs, owned, token);
    }

    fn shutdown_write(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        assert!(
            !entry.send.pending,
            "shutdown_write while a send is pending on this socket"
        );
        let result = entry.stream.shutdown(Shutdown::Write);
        self.push(token, Completion::Done(result));
    }

    fn close(&mut self, sock: Sock, token: u64) -> bool {
        if self.table.get(sock.key()).is_none() {
            self.push(token, Completion::Done(Err(not_found())));
            return false;
        }
        self.waiting.remove(&mut self.table, sock);
        let mut entry = self.table.remove(sock.key()).expect("live socket");
        if let Some(recv) = entry.recv.take() {
            self.push(recv.token, Completion::Recv(Err(canceled()), false));
        }
        // For a send whose result is already queued, that completion is the last completion.
        let send = &mut entry.send;
        if send.pending && !send.finished {
            self.finished.push_back(send.finish(sock, Err(canceled())));
        }
        if let Some(connect) = entry.connect.take() {
            self.push(connect, Completion::Done(Err(canceled())));
        }
        // On Unix the socket is not deregistered before it is closed below. kqueue drops the registration when
        // the descriptor is closed. epoll drops it when the last descriptor of the connection is closed: while a
        // duplicate is open elsewhere (a clone of a stream given to `attach`, a child process), the registration
        // stays and its events carry this socket's dead number. On mio's poll(2) and event port backends
        // dropping the stream deregisters it. An event for a closed socket, fetched before the close or arriving
        // after it, is rejected by the generation of its key
        // (`close::event_already_fetched_for_a_closed_sock_is_dropped` in `tests/runtime`). Elsewhere it is
        // deregistered first; even if that fails, closing the socket removes the registration too.
        #[cfg(not(unix))]
        let _ = self.registry.deregister(&mut entry.stream);
        drop(entry);
        self.push(token, Completion::Done(Ok(())));
        true
    }

    fn request_turn(&mut self) {
        self.turn = true;
    }

    fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.peer_addr()
    }

    fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.local_addr()
    }

    fn socket(&self, sock: Sock) -> io::Result<SocketRef<'_>> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        Ok(SocketRef::new(&entry.stream))
    }

    #[inline]
    fn buffer_stats(&self) -> BufferStats {
        self.pool.stats(self.waiting.len, self.waiting.since)
    }

    fn recv_waiting_since(&self, sock: Sock) -> io::Result<Option<Instant>> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        Ok(entry.waiting.as_ref().map(|link| self.waiting.joined(link)))
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn read_armed(&self, sock: Sock, token: u64) -> bool {
        self.table
            .get(sock.key())
            .is_some_and(|entry| entry.read_armed(token))
    }
}

#[cfg(test)]
mod tests {
    use super::{Link, Part, Sending, Socks, WaitList, Waiter};
    use crate::buf::{Buf, Sizes, RESERVED_BUFS};
    use crate::engine::{Arm, BufferStore, Engine};
    use crate::handler::Completion;
    use crate::poll::pool::Pool;
    use crate::poll::run::COMPLETION_BATCH;
    use crate::slab::Slab;
    use crate::sock::Sock;
    use std::io::Write;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    impl Waiter for Option<Link> {
        fn link(&mut self) -> &mut Option<Link> {
            self
        }
    }

    #[test]
    fn finish_recv_requires_delivery_and_an_idle_socket() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = mio::Poll::new().unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            crate::ReadPolicy::default(),
        );
        let (_peer, stream) = socket_with(&listener, 1);
        let sock = socks.insert(stream, true, true, None).unwrap();
        socks.recv(sock, 77, Arm::Continuing);
        assert!(!socks.finish_recv(sock, 77));
        socks.read_round();
        assert!(!socks.finish_recv(sock, 77));
        let Completion::Recv(Ok(Some(buf)), true) = socks.pop().unwrap().completion else {
            panic!("missing packet")
        };
        assert_eq!(buf.len(), 1);
        if cfg!(windows) {
            assert!(!socks.finish_recv(sock, 77));
            socks.read_round();
        }
        assert!(!socks.finish_recv(sock, 78));
        socks.push(9, Completion::Done(Ok(())));
        assert!(!socks.finish_recv(sock, 77));
        assert_eq!(socks.pop().unwrap().token, 9);
        assert!(socks.finish_recv(sock, 77));
        assert!(!socks.finish_recv(sock, 77));
        assert!(socks.pop().is_none());
        assert_eq!(pool.free(), sizes.count - 1);
        pool.give(buf.bid);
        socks.recv(sock, 78, Arm::Buffer);
        assert!(!socks.finish_recv(sock, 78));
        assert!(socks.disarm_recv(sock).is_ok());
        socks.recv(sock, 79, Arm::Continuing);
        socks.table.get_mut(sock.key()).unwrap().read_closed = true;
        assert!(!socks.finish_recv(sock, 79));
        socks.cancel_recv(sock, 99);
        let end = socks.pop().unwrap();
        assert_eq!(end.token, 79);
        assert!(matches!(end.completion, Completion::Recv(Err(_), false)));
        let cancel = socks.pop().unwrap();
        assert_eq!(cancel.token, 99);
        assert!(matches!(cancel.completion, Completion::Done(Ok(()))));
        assert!(socks.pop().is_none());
    }

    #[test]
    fn finish_recv_preserves_the_remaining_buffer_and_rejects_a_recycled_slot() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = mio::Poll::new().unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            crate::ReadPolicy::default(),
        );
        let (_peer, stream) = socket_with(&listener, sizes.buffer + 1);
        let sock = socks.insert(stream, true, true, None).unwrap();
        socks.table.get_mut(sock.key()).unwrap().full = true;
        socks.recv(sock, 7, Arm::Continuing);
        socks.read_round();
        if cfg!(windows) {
            socks.read_round();
        }
        for len in [sizes.buffer, 1] {
            assert!(!socks.finish_recv(sock, 7));
            let done = socks.pop().unwrap();
            assert_eq!(done.token, 7);
            let Completion::Recv(Ok(Some(buf)), true) = done.completion else {
                panic!("expected both buffers of the read");
            };
            assert_eq!(buf.len(), len);
            pool.give(buf.bid);
        }
        assert!(socks.finish_recv(sock, 7));
        assert!(socks.close(sock, 8));
        assert_eq!(socks.pop().unwrap().token, 8);
        assert!(socks.pop().is_none());

        let (_other, stream) = socket_with(&listener, 1);
        let next = socks.insert(stream, false, true, None).unwrap();
        socks.recv(next, 7, Arm::Continuing);
        assert!(!socks.finish_recv(sock, 7));
        assert!(socks.finish_recv(next, 7));
        socks.recv(next, 7, Arm::Continuing);
        assert!(socks.finish_recv(next, 7));
        assert!(socks.pop().is_none());
    }

    // The queue read from the front by `next` and from the back by `prev`; both must give the same order.
    fn order(list: &WaitList, table: &mut Slab<Option<Link>>) -> Vec<Sock> {
        let mut forward = Vec::new();
        let mut at = list.head;
        while let Some(sock) = at {
            forward.push(sock);
            at = WaitList::linked(table, sock).next;
        }
        let mut backward = Vec::new();
        let mut at = list.tail;
        while let Some(sock) = at {
            backward.push(sock);
            at = WaitList::linked(table, sock).prev;
        }
        backward.reverse();
        assert_eq!(forward, backward);
        assert_eq!(forward.len(), list.len);
        forward
    }

    #[test]
    fn wait_list_keeps_order_and_length_through_removal_anywhere() {
        let mut table = Slab::new();
        let [a, b, c, d, e] = std::array::from_fn(|_| Sock::from_key(table.insert(None)));
        let mut list = WaitList::default();
        assert_eq!(
            std::mem::size_of::<Option<Link>>(),
            3 * std::mem::size_of::<Sock>()
        );
        list.push_back(&mut table, a, Instant::now());
        let since = list.since.unwrap();
        for sock in [b, c, d, e] {
            list.push_back(&mut table, sock, since);
        }
        assert_eq!(order(&list, &mut table), [a, b, c, d, e]);

        // From the middle, the front, and the back.
        list.remove(&mut table, c);
        assert_eq!(order(&list, &mut table), [a, b, d, e]);
        list.remove(&mut table, a);
        assert_eq!(order(&list, &mut table), [b, d, e]);
        list.remove(&mut table, e);
        assert_eq!(order(&list, &mut table), [b, d]);
        // A socket not in the queue is left alone.
        list.remove(&mut table, c);
        assert_eq!(order(&list, &mut table), [b, d]);

        // A removed socket goes to the back again.
        let later = since + Duration::from_secs(5);
        list.push_back(&mut table, c, later);
        list.push_back(&mut table, a, later);
        assert_eq!(list.joined(WaitList::linked(&mut table, a)), later);
        assert_eq!(order(&list, &mut table), [b, d, c, a]);
        assert_eq!(list.pop_front(&mut table), Some(b));
        list.remove(&mut table, a);
        assert_eq!(order(&list, &mut table), [d, c]);
        list.push_back(&mut table, e, later);
        assert_eq!(order(&list, &mut table), [d, c, e]);
        assert_eq!(list.since, Some(since));
        assert_eq!(list.joined(WaitList::linked(&mut table, d)), since);
        assert_eq!(list.joined(WaitList::linked(&mut table, c)), later);

        // Emptied from both ends, it takes sockets again from the start.
        assert_eq!(list.pop_front(&mut table), Some(d));
        list.remove(&mut table, e);
        list.remove(&mut table, c);
        assert!(order(&list, &mut table).is_empty());
        assert_eq!(list.pop_front(&mut table), None);
        assert_eq!(list.since, None);
        let restart = Instant::now();
        list.push_back(&mut table, b, restart);
        assert!(list.since.unwrap() >= restart);
        assert_eq!(order(&list, &mut table), [b]);
    }

    // A send of parts with these lengths, with the empty parts at the front passed over as `start_send` does.
    fn sending(lens: &[u32]) -> Sending {
        let mut send = Sending {
            parts: lens
                .iter()
                .map(|&end| Part::Buf {
                    bid: 0,
                    start: 0,
                    end,
                })
                .collect(),
            ..Sending::default()
        };
        send.advance(0);
        send
    }

    // The first part not written whole, the start of each part, and the bytes written.
    fn state(send: &Sending) -> (usize, Vec<u32>, usize) {
        (
            send.at,
            send.parts
                .iter()
                .map(|part| match part {
                    Part::Buf { start, .. } => *start,
                    _ => unreachable!(),
                })
                .collect(),
            send.written,
        )
    }

    #[test]
    fn advance_follows_writes_that_end_inside_a_part_at_its_end_and_past_empty_parts() {
        let mut send = sending(&[0, 5, 0, 16]);
        assert_eq!(state(&send), (1, vec![0, 0, 0, 0], 0));
        // Ends inside the second part.
        send.advance(3);
        assert_eq!(state(&send), (1, vec![0, 3, 0, 0], 3));
        // Ends inside the second part again, after the first write.
        send.advance(1);
        assert_eq!(state(&send), (1, vec![0, 4, 0, 0], 4));
        // Ends exactly at the end of the second part: the empty third part is passed over too.
        send.advance(1);
        assert_eq!(state(&send), (3, vec![0, 4, 0, 0], 5));
        // Writes the rest.
        send.advance(16);
        assert_eq!(state(&send), (4, vec![0, 4, 0, 0], 21));

        // One write that crosses from the first part into the second.
        let mut send = sending(&[4, 4]);
        send.advance(6);
        assert_eq!(state(&send), (1, vec![0, 2], 6));
    }

    // A connected socket whose peer wrote `bytes` bytes, once the whole of them is in the socket, so that a read
    // of one buffer fills it. The peer connection is returned to keep the socket open.
    fn socket_with(
        listener: &std::net::TcpListener,
        bytes: usize,
    ) -> (std::net::TcpStream, mio::net::TcpStream) {
        let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        peer.write_all(&vec![0; bytes]).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut held = vec![0u8; bytes];
        let deadline = Instant::now() + Duration::from_secs(5);
        while stream.peek(&mut held).unwrap() < bytes {
            assert!(Instant::now() < deadline, "the bytes did not arrive");
        }
        stream.set_nonblocking(true).unwrap();
        (peer, mio::net::TcpStream::from_std(stream))
    }

    // A stale watch is not observable through the slab: its old token would simply be ignored.
    // Check the rejecting poller itself while the returned connection is still open and readable.
    #[cfg(unix)]
    #[test]
    fn rejected_attach_leaves_no_watch_on_the_destination() {
        use super::{Fail, FAIL};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let mut poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            pool,
            crate::ReadPolicy::default(),
        );
        let (_peer, stream) = socket_with(&listener, 1);
        FAIL.set(Some(Fail::Register));
        let Err(crate::AttachError::Rejected { stream, .. }) = socks.attach(stream.into(), false)
        else {
            panic!("expected the rejected stream");
        };
        let (_other, control) = socket_with(&listener, 1);
        let control = socks.insert(control, true, true, None).unwrap();
        let mut events = mio::Events::with_capacity(8);
        poll.poll(&mut events, Some(Duration::from_secs(5)))
            .unwrap();
        assert!(events
            .iter()
            .any(|e| e.token() == control.token() && e.is_readable()));
        assert!(events.iter().all(|e| e.token() == control.token()));
        let sock = socks.attach(stream, false).unwrap();
        socks.recv(sock, 1, Arm::Buffer);
        socks.read_round();
        let Completion::Recv(Ok(Some(buf)), false) = socks.pop().unwrap().completion else {
            panic!("the rejected stream lost input");
        };
        assert_eq!(buf.len(), 1);
        socks.pool.give(buf.bid);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_existing_epoll_watch_is_removed_before_returning_the_stream() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            pool,
            crate::ReadPolicy::default(),
        );
        let (_peer, mut stream) = socket_with(&listener, 1);
        // Reproduce the kernel state left by a duplicated fd without racing other tests for fd reuse.
        poll.registry()
            .register(&mut stream, mio::Token(1), super::INTERESTS)
            .unwrap();
        let Err(crate::AttachError::Rejected { stream, error }) =
            socks.attach(stream.into(), false)
        else {
            panic!("an old watch must not close the connection");
        };
        assert_eq!(error.raw_os_error(), Some(libc::EEXIST));
        let sock = socks.attach(stream, false).unwrap();
        assert!(socks.peer_addr(sock).is_ok());
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    #[test]
    fn a_retained_tls_read_keeps_its_wait_time_and_turn() {
        use super::{Detach, Fail, FAIL};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            crate::ReadPolicy::default(),
        );
        let (_first, a) = socket_with(&listener, 1);
        let (_second, b) = socket_with(&listener, 1);
        let a = socks.insert(a, true, true, None).unwrap();
        let b = socks.insert(b, true, true, None).unwrap();
        let mut held = Vec::new();
        while pool.free() > RESERVED_BUFS {
            held.push(pool.take().unwrap());
        }
        socks.recv(a, 11, Arm::Read);
        socks.recv(b, 12, Arm::Read);
        socks.read_round();
        let since = socks.recv_waiting_since(a).unwrap().unwrap();
        let before = socks.buffer_stats();
        assert_eq!(before.waiting, 2);
        assert!(socks.read_armed(a, 11));
        assert!(!socks.read_armed(a, 12));
        assert!(socks.read_armed(b, 12));
        assert_eq!(socks.recv_waiting_since(a).unwrap(), Some(since));
        FAIL.set(Some(Fail::Deregister));
        assert!(matches!(socks.detach(a, Some(11)), Detach::Retained(_)));
        assert_eq!(socks.recv_waiting_since(a).unwrap(), Some(since));
        assert_eq!(socks.buffer_stats().waiting_since, before.waiting_since);
        pool.give(held.pop().unwrap());
        socks.read_round();
        assert!(!socks.read_armed(a, 11));
        assert!(socks.read_armed(b, 12));
        let first = socks.pop().unwrap();
        assert_eq!(first.token, 11);
        assert_eq!(socks.buffer_stats().deferred, before.deferred);
        let Completion::Recv(Ok(Some(buf)), false) = first.completion else {
            panic!("expected the first waiting TLS read");
        };
        assert!(matches!(socks.detach(b, Some(12)), Detach::Detached(_)));
        assert!(!socks.read_armed(b, 12));
        socks.recv(a, 11, Arm::Buffer);
        assert!(!socks.read_armed(a, 11));
        socks.disarm_recv(a).unwrap();
        assert_eq!(socks.buffer_stats().waiting, 0);
        pool.give(buf.bid);
        for bid in held {
            pool.give(bid);
        }
    }

    // A full one-shot read and a read forced down to one buffer by the pool must both
    // leave the 64 KiB resume target in place. The latter also exercises the wait list.
    #[test]
    fn adaptive_reads_respect_one_shot_receives_and_the_pool_reserve() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 256 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        for (arm, limited, expected) in [
            (Arm::Buffer, false, 1),
            (Arm::Continuing, true, 1),
            (Arm::Continuing, false, 4),
        ] {
            let mut socks = Socks::new(
                poll.registry().try_clone().unwrap(),
                Rc::clone(&pool),
                crate::ReadPolicy::Adaptive,
            );
            let (_peer, stream) = socket_with(&listener, sizes.buffer);
            let sock = socks.insert(stream, true, true, None).unwrap();
            socks.recv(sock, 1, arm);
            let mut taken = Vec::new();
            if limited {
                while pool.free() > RESERVED_BUFS {
                    taken.push(pool.take().unwrap());
                }
                socks.read_round();
                assert_eq!(socks.waiting.len, 1);
                pool.give(taken.pop().unwrap());
            }
            let w = socks.windows.get(sock.key()).unwrap();
            w.record(&Ok(64 << 10), 256 << 10, false);
            let returned = socks.buffer_stats().returned;
            crate::poll::run::READS.take();
            socks.read_round();
            assert_eq!(crate::poll::run::READS.take(), [(expected, sizes.buffer)]);
            assert_eq!(socks.buffer_stats().returned, returned);
            let Completion::Recv(Ok(Some(buf)), more) = socks.pop().unwrap().completion else {
                panic!("expected a full buffer");
            };
            assert_eq!(more, arm == Arm::Continuing);
            assert_eq!(socks.windows.get(sock.key()).unwrap().target(sizes), 4);
            pool.give(buf.bid);
            for bid in taken {
                pool.give(bid);
            }
            assert_eq!(pool.free(), sizes.count);
        }
    }

    // The first two large reads must yield to new events. If those events turn out to be large reads too,
    // another wave of events must not displace the connection that was waiting all along.
    #[test]
    fn new_reads_can_pass_bulk_but_cannot_keep_it_waiting() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 32 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            crate::ReadPolicy::Adaptive,
        );
        let mut peers = Vec::new();
        let mut arm = |socks: &mut Socks, token, bytes, ready| {
            let (peer, stream) = socket_with(&listener, bytes);
            peers.push(peer);
            let sock = socks.insert(stream, ready, true, None).unwrap();
            if bytes > sizes.buffer {
                let window = socks.windows.get(sock.key()).unwrap();
                // A full single buffer raises the next target without starting the adaptive idle clock.
                window.record(&Ok(sizes.buffer), sizes.buffer, false);
            }
            socks.recv(sock, token, Arm::Continuing);
            if !ready {
                socks.table.get_mut(sock.key()).unwrap().readable = true;
                socks.queue_read(sock);
            }
        };
        let round = |socks: &mut Socks| {
            socks.read_round();
            let mut tokens = Vec::new();
            while let Some(done) = socks.pop() {
                let Completion::Recv(Ok(Some(buf)), true) = done.completion else {
                    panic!("expected a received buffer");
                };
                tokens.push(done.token);
                pool.give(buf.bid);
            }
            tokens
        };
        for token in 1..=3 {
            arm(&mut socks, token, sizes.buffer + 1, true);
        }
        assert_eq!(round(&mut socks), [1, 1, 2, 2]);
        for token in 4..=7 {
            arm(&mut socks, token, sizes.buffer + 1, false);
        }
        let mut first = round(&mut socks);
        arm(&mut socks, 8, 1, false);
        first.extend(round(&mut socks));
        first.sort_unstable();
        assert_eq!(first, [4, 4, 5, 5, 6, 6, 7, 7]);
        arm(&mut socks, 9, 1, false);
        let next = round(&mut socks);
        assert_eq!(next, [3, 3, 8, 9]);
    }

    // Short multi-buffer reads can reach both limits without an intervening delivery. Even if the handler
    // immediately fills the completion queue again, the next round must read the socket left behind.
    #[test]
    fn the_bulk_limit_does_not_lose_the_next_rounds_read_allowance() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 32 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            Default::default(),
        );
        let mut peers = Vec::new();
        for (token, bytes) in [(1, sizes.buffer + 1), (2, sizes.buffer + 1), (3, 1)] {
            let (peer, stream) = socket_with(&listener, bytes);
            peers.push(peer);
            let sock = socks.insert(stream, true, true, None).unwrap();
            socks.table.get_mut(sock.key()).unwrap().full = true;
            socks.recv(sock, token, Arm::Continuing);
        }
        for _ in 0..COMPLETION_BATCH - 4 {
            socks.push(0, Completion::Done(Ok(())));
        }
        socks.read_round();
        assert_eq!(socks.finished.len(), COMPLETION_BATCH);
        for _ in 0..COMPLETION_BATCH {
            if let Completion::Recv(Ok(Some(buf)), _) = socks.pop().unwrap().completion {
                pool.give(buf.bid);
            }
            socks.push(0, Completion::Done(Ok(())));
        }
        socks.read_round();
        let done = socks.finished.pop_back().unwrap();
        assert_eq!(done.token, 3);
        let Completion::Recv(Ok(Some(buf)), true) = done.completion else {
            panic!("expected the last socket's byte");
        };
        assert_eq!(buf.len(), 1);
        pool.give(buf.bid);
    }

    /// Catches a round that hits the completion limit and moves the sockets it has not read (copies them to the
    /// front of another queue) instead of leaving them where they are. It reads the first socket, then must leave
    /// the two after it in place at the front, in order, with the socket read and queued again behind them.
    #[test]
    fn a_round_that_hits_the_completion_limit_leaves_the_sockets_not_read_in_place() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::default();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            pool,
            Default::default(),
        );
        let mut peers = Vec::new();
        let mut numbers = Vec::new();
        // The first socket's read fills its buffer, so its continuing receive queues it again.
        for bytes in [sizes.buffer, 1, 1] {
            let (peer, stream) = socket_with(&listener, bytes);
            peers.push(peer);
            numbers.push(socks.insert(stream, true, true, None).unwrap());
        }
        let (first, second, third) = (numbers[0], numbers[1], numbers[2]);
        for (at, &sock) in numbers.iter().enumerate() {
            socks.recv(sock, at as u64 + 1, Arm::Continuing);
        }
        // The round has room for exactly one completion more.
        for _ in 0..COMPLETION_BATCH - 1 {
            socks.push(0, Completion::Done(Ok(())));
        }
        // The second socket is not read; after the round it must be first, at the same address.
        let unread = &socks.reads[1] as *const Sock;
        socks.read_round();
        assert_eq!(
            &socks.reads[0] as *const Sock, unread,
            "a socket not read was moved"
        );
        assert_eq!(
            socks.reads.iter().copied().collect::<Vec<_>>(),
            [second, third, first]
        );
        assert_eq!(socks.finished.len(), COMPLETION_BATCH);
        drop(peers);
    }

    /// Catches a round with the allowance that reads nothing because no buffer is free and drops the allowance:
    /// the round after it would read only while less than a round's worth waits, so rounds that alternate between
    /// too many waiting completions and no free buffer would never read.
    #[test]
    fn a_round_with_the_allowance_that_reads_nothing_keeps_it() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::default();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            Default::default(),
        );
        let (peer, stream) = socket_with(&listener, 1);
        let sock = socks.insert(stream, true, true, None).unwrap();
        socks.recv(sock, 1, Arm::Continuing);
        // A round's worth waits, and the round before was cut.
        for _ in 0..COMPLETION_BATCH {
            socks.push(0, Completion::Done(Ok(())));
        }
        socks.reads_cut = true;
        // No buffer is free above the reserve.
        let mut taken = Vec::new();
        while pool.free() > RESERVED_BUFS {
            taken.push(pool.take().unwrap());
        }
        socks.read_round();
        assert_eq!(socks.finished.len(), COMPLETION_BATCH, "a socket was read");
        assert!(
            socks.reads_cut,
            "the allowance was dropped by a round that read nothing"
        );
        // With buffers free again, the round reads whatever waits.
        for bid in taken {
            pool.give(bid);
        }
        socks.read_round();
        assert_eq!(
            socks.finished.len(),
            COMPLETION_BATCH + 1,
            "the socket was not read"
        );
        drop(peer);
    }

    #[test]
    fn close_returns_a_blocked_vector_once_and_an_empty_suffix_does_not_wait() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = mio::Poll::new().unwrap();
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::new(Pool::new(Sizes::default()).unwrap()),
            Default::default(),
        );
        let (_peer, stream) = socket_with(&listener, 1);
        let sock = socks.insert(stream, true, false, None).unwrap();
        let bytes = b"before".to_vec();
        let original = bytes.as_ptr();
        socks.send_vectored(sock, &[], Some((bytes, 6)), 1);
        let first = socks.pop().unwrap();
        assert_eq!(first.token, 1);
        let Completion::Sent(Ok(0), Some(bytes)) = first.completion else {
            panic!("an empty suffix must finish immediately");
        };
        socks.send_vectored(sock, &[], Some((bytes, 1)), 2);
        assert!(socks.pop().is_none());
        socks.close(sock, 3);
        let canceled = socks.pop().unwrap();
        assert_eq!(canceled.token, 2);
        let Completion::Sent(Err(error), Some(bytes)) = canceled.completion else {
            panic!("expected a canceled send");
        };
        assert_eq!(error.raw_os_error(), crate::sock::canceled().raw_os_error());
        assert_eq!(bytes.as_ptr(), original);
        assert_eq!(bytes, b"before");
        assert_eq!(socks.pop().unwrap().token, 3);
        assert!(socks.pop().is_none());
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn a_partial_vector_write_followed_by_no_buffers_returns_the_full_vector() {
        use std::io::Read;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let poll = mio::Poll::new().unwrap();
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::new(Pool::new(Sizes::default()).unwrap()),
            Default::default(),
        );
        let (mut peer, stream) = socket_with(&listener, 1);
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let sock = socks.insert(stream, true, true, None).unwrap();
        crate::poll::run::WRITE_FAULTS.with(|faults| faults.borrow_mut().extend([Some(3), None]));
        socks.send_vectored(sock, &[], Some((b"--abcdef".to_vec(), 2)), 1);
        let Completion::Sent(Err(error), Some(bytes)) = socks.pop().unwrap().completion else {
            panic!("expected a send error");
        };
        assert!(crate::sock::is_no_buffers(&error));
        assert_eq!(bytes, b"--abcdef");
        let mut got = [0; 3];
        peer.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"abc");
    }

    /// Catches an empty send that waits for a write event when the socket is not writable after an earlier write
    /// blocked, instead of ending at once with `Sent(Ok(0), None)`. Without that, the socket's next send and its
    /// `shutdown_write` wait for the peer to read. Both an empty `Buf` and an empty static slice must end at once.
    #[test]
    fn an_empty_send_ends_at_once_when_the_socket_is_not_writable() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::default();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            pool,
            Default::default(),
        );
        let peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let stream = mio::net::TcpStream::from_std(stream);
        let sock = socks.insert(stream, true, true, None).unwrap();
        // A write hit `WouldBlock`: the socket is not writable until an event comes.
        socks.table.get_mut(sock.key()).unwrap().writable = false;

        socks.send(sock, b"".into(), 1);
        match socks.finished.front() {
            Some(finished) => {
                assert_eq!(finished.token, 1);
                assert!(
                    matches!(&finished.completion, Completion::Sent(Ok(0), None)),
                    "an empty static send did not end at once"
                );
            }
            None => panic!("an empty static send did not end at once"),
        }
        socks.pop().expect("the empty static send ended");

        let bid = socks.pool.take().expect("a free buffer");
        let empty = Buf::new(bid, 0, sizes.buffer);
        socks.send(sock, (&empty).into(), 2);
        match socks.finished.front() {
            Some(finished) => {
                assert_eq!(finished.token, 2);
                assert!(
                    matches!(&finished.completion, Completion::Sent(Ok(0), None)),
                    "an empty buffer send did not end at once"
                );
            }
            None => panic!("an empty buffer send did not end at once"),
        }
        socks.pop();
        assert!(socks.finished.is_empty());
        drop(peer);
    }

    // Defects caught: a receive armed for one read that reads one buffer only after a full read, that stays armed
    // after its read, that reports `more` on its last buffer (the TLS stream would never arm again) or not on the
    // buffers before it (the stream would arm while buffers of the read are still to come), or that keeps the
    // buffers its read did not fill.
    #[test]
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn a_receive_of_one_read_fills_a_reads_worth_and_ends_with_its_last_buffer() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let sizes = Sizes::new(16 << 10, 64 << 10, 1 << 20).unwrap();
        let poll = mio::Poll::new().unwrap();
        let pool = Rc::new(Pool::new(sizes).unwrap());
        let mut socks = Socks::new(
            poll.registry().try_clone().unwrap(),
            Rc::clone(&pool),
            crate::ReadPolicy::default(),
        );
        // One full buffer for the first read, then two and a half for the second.
        let (_peer, stream) = socket_with(&listener, sizes.buffer * 7 / 2);
        let sock = socks.insert(stream, true, true, None).unwrap();
        let mut reads = Vec::new();
        let mut got = Vec::new();
        for _ in 0..2 {
            socks.recv(sock, 1, Arm::Read);
            crate::poll::run::READS.take();
            socks.read_round();
            reads.extend(crate::poll::run::READS.take());
            let mut buffers = Vec::new();
            while let Some(finished) = socks.pop() {
                let Completion::Recv(Ok(Some(buf)), more) = finished.completion else {
                    panic!("expected a buffer");
                };
                buffers.push((buf.len(), more));
                pool.give(buf.bid);
            }
            got.push(buffers);
        }
        assert_eq!(reads, [(1, sizes.buffer), (4, sizes.buffer * 5 / 2)]);
        assert_eq!(got[0], [(sizes.buffer, false)]);
        assert_eq!(
            got[1],
            [
                (sizes.buffer, true),
                (sizes.buffer, true),
                (sizes.buffer / 2, false)
            ]
        );
        // The buffer the second read did not fill went back.
        assert_eq!(pool.free(), sizes.count);
        // The receive ended with its read, so another can be armed, and taken back before it reads.
        socks.recv(sock, 1, Arm::Read);
        assert!(socks.disarm_recv(sock).is_ok());
        socks.recv(sock, 1, Arm::Continuing);
        let refused = socks.disarm_recv(sock).unwrap_err();
        assert_eq!(refused.kind(), std::io::ErrorKind::InvalidInput);
    }
}
