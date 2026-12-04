//! The socket table of the poll path: the sockets the runtime owns, each socket's pending requests, and the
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
//! Each socket has one group (at first the default group), and while a receive is armed the socket is one flow
//! of its group (`flows`). [`Entry::take_recv`] is the only place that turns receiving off, and flows are
//! removed only there. With at most one group with flow, each socket in the read queue is read once; with two
//! or more, the read queue is put into group queues and sockets are taken out by share and read
//! ([`Socks::read_round`]).
//!
//! One read is one buffer. But if the socket's previous read filled the buffer it took, the next read fills
//! `Sizes::read / Sizes::buffer` buffers with one `readv` ([`Socks::read_one`]). A receive completion is
//! produced for each received buffer, in order.
//!
//! Each group has a limit on the number of buffers its receives can hold together (`Flows::limit`). The sockets
//! of a group at the limit are not read and are kept in the group's waiting queue (`waiting`). Their receives
//! do not end. When the group's buffers come back, that queue is put in front of the read queue at the start
//! of the next round.

use crate::buf::{Buf, BufferStats, MAX_BUFFER_SIZE, MIN_BUFFER_SIZE};
use crate::flows::Flows;
use crate::handler::Completion;
use crate::poll::pool::Pool;
use crate::poll::run::COMPLETION_BATCH;
use crate::shares::Group;
use crate::slab::Slab;
use crate::sock::{canceled, no_buffers, not_found, Sock};
use mio::event::Event;
use mio::net::TcpStream;
use mio::{Interest, Registry};
use std::cell::RefMut;
use std::collections::VecDeque;
use std::io::{self, ErrorKind, IoSliceMut, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::rc::Rc;

// The maximum number of buffers one read fills: the upper bound of bytes read at once divided by the lower
// bound of the buffer size (`buf::Sizes`).
const MAX_READ_BUFS: usize = MAX_BUFFER_SIZE / MIN_BUFFER_SIZE;

/// One completion to deliver to the handler.
pub(crate) struct Finished {
    pub(crate) token: u64,
    pub(crate) completion: Completion,
    /// For a send completion, the socket and the buffer. "Sending" is turned off right before delivery.
    pub(crate) sent: Option<(Sock, u16)>,
}

struct Recv {
    token: u64,
    // Whether the receive ends after receiving one buffer.
    once: bool,
}

struct Sending {
    token: u64,
    bid: u16,
    // The range to send. It is the `Buf` range at the time of the request, and `start` advances with each write.
    start: u32,
    end: u32,
    // The start of the original range. Used to count the bytes sent.
    first: u32,
    // The result has been put in the completion queue. Until delivered, the send counts as pending.
    finished: bool,
}

struct Entry {
    stream: TcpStream,
    group: Group,
    readable: bool,
    writable: bool,
    read_closed: bool,
    // In the read queue (`reads`) or a group queue. It is in only one of the two, and only once.
    queued: bool,
    // At the group's limit and in the group's waiting queue (`Socks::waiting`). Turned off when the receive ends
    // (a number left in the queue is skipped when taken out).
    waiting: bool,
    // Was at the limit and was taken out to be looked at again. If it hits the limit again, `deferred` is not
    // counted again. Turned off when read.
    woken: bool,
    // The previous read filled the buffer it took. The next read fills several buffers.
    full: bool,
    // The token of a connect waiting to be established.
    connect: Option<u64>,
    recv: Option<Recv>,
    send: Option<Sending>,
}

impl Entry {
    // Turns off the armed receive. This is the only place that turns receiving off, and if a receive was armed,
    // it removes the group's flow.
    fn take_recv(&mut self, flows: &mut Flows) -> Option<Recv> {
        let recv = self.recv.take()?;
        self.waiting = false;
        self.woken = false;
        flows.end(self.group);
        Some(recv)
    }
}

pub(crate) struct Socks {
    registry: Registry,
    table: Slab<Entry>,
    pool: Rc<Pool>,
    flows: Flows,
    // Completions to deliver. They are delivered in the order they were put in.
    finished: VecDeque<Finished>,
    // Sockets to read in this round. In a round that splits by share, they move to group queues at the start of
    // the round.
    reads: Vec<Sock>,
    // The queue being read in this round. It is swapped with `reads` and kept empty, so that it is not allocated
    // every round.
    reading: Vec<Sock>,
    // For each group slot number, the sockets waiting because the group is at its limit.
    waiting: Vec<Vec<Sock>>,
    // Groups whose buffers came back after they were at the limit. At the start of a round, each such group's
    // waiting queue is put in front of the read queue.
    returned: Vec<Group>,
    // request_turn was called.
    turn: bool,
}

impl Socks {
    pub(crate) fn new(registry: Registry, pool: Rc<Pool>) -> Socks {
        Socks {
            registry,
            table: Slab::new(),
            pool,
            flows: Flows::new(),
            finished: VecDeque::new(),
            reads: Vec::new(),
            reading: Vec::new(),
            waiting: Vec::new(),
            returned: Vec::new(),
            turn: false,
        }
    }

    /// Whether the next round must run without waiting: completions to deliver or sockets to read (in the read
    /// queue or group queues) remain, a turn was requested, or buffers came back to a group that was at its limit.
    pub(crate) fn busy(&self) -> bool {
        self.turn
            || !self.finished.is_empty()
            || !self.reads.is_empty()
            || self.flows.queued() > 0
            || self.pool.groups().has_returned()
            || (self.flows.limit_rose() && self.pool.groups().any_blocked())
    }

    pub(crate) fn request_turn(&mut self) {
        self.turn = true;
    }

    /// Takes out the turn requested in the last round.
    pub(crate) fn take_turn(&mut self) -> bool {
        std::mem::take(&mut self.turn)
    }

    fn push(&mut self, token: u64, completion: Completion) {
        self.finished.push_back(Finished {
            token,
            completion,
            sent: None,
        });
    }

    /// Takes out one completion to deliver. For a send completion, turns off "sending" and clears the socket's
    /// send.
    pub(crate) fn pop(&mut self) -> Option<Finished> {
        let finished = self.finished.pop_front()?;
        if let Some((sock, bid)) = finished.sent {
            self.pool.end_send(bid);
            if let Some(entry) = self.table.get_mut(sock.key()) {
                entry.send = None;
            }
        }
        Some(finished)
    }

    // Puts the socket in the table, registers it for read and write edges, and puts it in the default group. If
    // `ready`, reading and writing count as worth trying from the start.
    fn insert(&mut self, stream: TcpStream, ready: bool, connect: Option<u64>) -> io::Result<Sock> {
        let key = self.table.insert(Entry {
            stream,
            group: Group::default(),
            readable: ready,
            writable: ready,
            read_closed: false,
            queued: false,
            waiting: false,
            woken: false,
            full: false,
            connect,
            recv: None,
            send: None,
        });
        let sock = Sock::from_key(key);
        let entry = self.table.get_mut(key).expect("just inserted");
        let registered = self.registry.register(
            &mut entry.stream,
            sock.token(),
            Interest::READABLE | Interest::WRITABLE,
        );
        if let Err(error) = registered {
            self.table.remove(key);
            return Err(error);
        }
        self.flows
            .join(Group::default())
            .expect("the default group is alive");
        Ok(sock)
    }

    /// Adds an accepted connection. It has never been blocked, so reading and writing count as worth trying.
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> io::Result<Sock> {
        stream.set_nodelay(true)?;
        self.insert(stream, true, None)
    }

    /// Starts a connection. Also returns `true` if the socket was put in the table. If it fails on the spot, the
    /// result is a dead number and `Done(Err)`.
    ///
    /// `TCP_NODELAY` is turned on after the connection is established. On macOS, when a loopback connection was
    /// refused on the spot, the `setsockopt` that tried to turn it on before connecting failed with `EINVAL`, so
    /// the refusal looked like a different error.
    pub(crate) fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool) {
        let started = TcpStream::connect(addr);
        match started.and_then(|stream| self.insert(stream, false, Some(token))) {
            Ok(sock) => (sock, true),
            Err(error) => {
                self.push(token, Completion::Done(Err(error)));
                (Sock::DEAD, false)
            }
        }
    }

    pub(crate) fn attach(&mut self, stream: std::net::TcpStream) -> io::Result<Sock> {
        stream.set_nonblocking(true)?;
        self.insert(TcpStream::from_std(stream), true, None)
    }

    /// Detaches the socket. The second value tells whether its slot was removed from the table.
    pub(crate) fn detach(&mut self, sock: Sock) -> (io::Result<std::net::TcpStream>, bool) {
        let Some(entry) = self.table.get(sock.key()) else {
            return (Err(not_found()), false);
        };
        if entry.recv.is_some() || entry.send.is_some() || entry.connect.is_some() {
            let busy = io::Error::new(ErrorKind::ResourceBusy, "socket has a pending request");
            return (Err(busy), false);
        }
        let mut entry = self.table.remove(sock.key()).expect("live socket");
        self.flows.leave(entry.group);
        let detached = self
            .registry
            .deregister(&mut entry.stream)
            .map(|()| entry.stream.into());
        (detached, true)
    }

    /// Creates a group whose share is `share`.
    pub(crate) fn create_group(&mut self, share: u32) -> io::Result<Group> {
        self.flows.create(share)
    }

    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.flows.set_share(group, share)
    }

    pub(crate) fn remove_group(&mut self, group: Group) -> io::Result<()> {
        self.flows.remove(group)
    }

    /// The group's receive buffer metrics. `NotFound` for a dead number.
    pub(crate) fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        let limit = self.flows.limit(group, self.pool.sizes().count)?;
        let groups = self.pool.groups();
        Ok(BufferStats {
            held: groups.held(group),
            limit,
            deferred: groups.deferred(group),
        })
    }

    /// The receive buffer metrics of the whole thread.
    pub(crate) fn buffer_stats_total(&self) -> BufferStats {
        let (held, deferred) = self.pool.groups().totals();
        BufferStats {
            held,
            limit: self.pool.sizes().count,
            deferred,
        }
    }

    /// Moves the socket to `group`. If a receive is armed or the socket is still in the read queue or a group
    /// queue, the group's flow count and queues would go out of step, so it is `ResourceBusy`.
    pub(crate) fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        let entry = self.table.get_mut(sock.key()).ok_or_else(not_found)?;
        if entry.group == group {
            return Ok(());
        }
        if entry.recv.is_some() || entry.queued {
            return Err(io::Error::new(
                ErrorKind::ResourceBusy,
                "socket has a pending receive or is waiting to be read",
            ));
        }
        self.flows.join(group)?;
        self.flows.leave(entry.group);
        entry.group = group;
        Ok(())
    }

    pub(crate) fn recv(&mut self, sock: Sock, token: u64, once: bool) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Recv(Err(not_found()), false));
        };
        assert!(
            entry.recv.is_none(),
            "a receive is already pending on this socket"
        );
        entry.recv = Some(Recv { token, once });
        self.flows.start(entry.group);
        if entry.readable && !entry.queued && !entry.waiting {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    pub(crate) fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        match entry.take_recv(&mut self.flows) {
            Some(recv) => {
                self.push(recv.token, Completion::Recv(Err(canceled()), false));
                self.push(token, Completion::Done(Ok(())));
            }
            None => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                self.push(token, Completion::Done(Err(none)));
            }
        }
    }

    pub(crate) fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.push(token, Completion::Sent(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "a send is already pending on this socket"
        );
        self.pool.start_send(buf.bid);
        entry.send = Some(Sending {
            token,
            bid: buf.bid,
            start: buf.start,
            end: buf.end,
            first: buf.start,
            finished: false,
        });
        if entry.writable {
            self.write(sock);
        }
    }

    pub(crate) fn shutdown_write(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.push(token, Completion::Done(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "shutdown_write while a send is pending on this socket"
        );
        let result = entry.stream.shutdown(Shutdown::Write);
        self.push(token, Completion::Done(result));
    }

    /// Closes the socket. `true` if it closed the slot of a live socket.
    pub(crate) fn close(&mut self, sock: Sock, token: u64) -> bool {
        let Some(mut entry) = self.table.remove(sock.key()) else {
            self.push(token, Completion::Done(Err(not_found())));
            return false;
        };
        if let Some(recv) = entry.take_recv(&mut self.flows) {
            self.push(recv.token, Completion::Recv(Err(canceled()), false));
        }
        self.flows.leave(entry.group);
        if let Some(send) = entry.send.take() {
            // For a send whose result is already queued, that completion is the last completion.
            if !send.finished {
                self.finished.push_back(Finished {
                    token: send.token,
                    completion: Completion::Sent(Err(canceled())),
                    sent: Some((sock, send.bid)),
                });
            }
        }
        if let Some(connect) = entry.connect.take() {
            self.push(connect, Completion::Done(Err(canceled())));
        }
        // Even if deregistering fails, the socket is closed below, so the registration goes away too.
        let _ = self.registry.deregister(&mut entry.stream);
        drop(entry);
        self.push(token, Completion::Done(Ok(())));
        true
    }

    pub(crate) fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.peer_addr()
    }

    pub(crate) fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.local_addr()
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
        if entry.writable && entry.send.as_ref().is_some_and(|send| !send.finished) {
            self.write(sock);
        }
        self.queue_read(sock);
    }

    // If a receive is armed and the socket is worth trying to read, puts it in this round's read queue.
    fn queue_read(&mut self, sock: Sock) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return;
        };
        if entry.recv.is_some() && entry.readable && !entry.queued && !entry.waiting {
            entry.queued = true;
            self.reads.push(sock);
        }
    }

    // Writes the pending send until it blocks. If even one byte was written or an error occurred, queues the
    // result.
    fn write(&mut self, sock: Sock) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let send = entry.send.as_mut().expect("pending send");
        let storage = self.pool.whole(send.bid);
        let result = loop {
            if send.start == send.end {
                break Some(Ok(()));
            }
            match (&entry.stream).write(&storage[send.start as usize..send.end as usize]) {
                Ok(0) => break Some(Err(ErrorKind::WriteZero.into())),
                Ok(n) => send.start += n as u32,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    entry.writable = false;
                    break None;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => break Some(Err(error)),
            }
        };
        drop(storage);
        let written = (send.start - send.first) as usize;
        let result = match result {
            // Blocked, but if something was written before, reports that much. Otherwise waits for a write event.
            None if written == 0 => return,
            None | Some(Ok(())) => Ok(written),
            Some(Err(_)) if written > 0 => Ok(written),
            Some(Err(error)) => Err(error),
        };
        send.finished = true;
        let (token, bid) = (send.token, send.bid);
        self.finished.push_back(Finished {
            token,
            completion: Completion::Sent(result),
            sent: Some((sock, bid)),
        });
    }

    /// This round's receiving. With at most one group with flow, each socket in the read queue is read once (one
    /// buffer, or `read_size` worth if the previous read was full); with two or more, reads are split by share
    /// ([`share_round`](Socks::share_round)). A socket whose receive continues and that is still worth trying to
    /// read is put back in the next round's queue.
    ///
    /// Reading stops once a round's worth of completions ([`COMPLETION_BATCH`]) waits to be delivered: the
    /// sockets not read stay at the front of the queue for the next round. Otherwise reads would outrun
    /// delivery, and the completions waiting for delivery would hold every buffer of the pool.
    ///
    /// If splitting stops while sockets remain in the group queues, they are all taken out without charging and
    /// put in front of the read queue. Armed receives are left as they are.
    pub(crate) fn read_round(&mut self) {
        self.wake_returned();
        if self.flows.shared() {
            return self.share_round();
        }
        if self.flows.queued() > 0 {
            let mut front = Vec::with_capacity(self.flows.queued() + self.reads.len());
            self.flows.drain(&mut front);
            front.append(&mut self.reads);
            self.reads = front;
        }
        std::mem::swap(&mut self.reads, &mut self.reading);
        // `queue_read` pushes to `self.reads` during the loop, so the queue is taken out for a while. An empty
        // `Vec` does not allocate.
        let mut reading = std::mem::take(&mut self.reading);
        for (at, &sock) in reading.iter().enumerate() {
            if self.finished.len() >= COMPLETION_BATCH {
                // The rest keep their `queued` flag and go before the sockets read in this round.
                self.reads.splice(0..0, reading[at..].iter().copied());
                break;
            }
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            entry.queued = false;
            if entry.recv.is_none() || !entry.readable {
                continue;
            }
            self.read_one(sock, MAX_READ_BUFS);
            self.queue_read(sock);
        }
        reading.clear();
        self.reading = reading;
    }

    // Puts the waiting sockets of groups whose buffers came back after being at the limit, or whose limit went
    // up, in front of the read queue. Only sockets waiting in that group are taken out (the numbers of sockets
    // whose receive ended or that moved to another group are skipped).
    fn wake_returned(&mut self) {
        let mut groups = self.pool.groups();
        if self.flows.take_limit_rose() {
            groups.wake_blocked();
        }
        groups.take_returned(&mut self.returned);
        drop(groups);
        if self.returned.is_empty() {
            return;
        }
        let mut front = Vec::new();
        for group in self.returned.drain(..) {
            let Some(waiting) = self.waiting.get_mut(group.slot()) else {
                continue;
            };
            for sock in waiting.drain(..) {
                let Some(entry) = self.table.get_mut(sock.key()) else {
                    continue;
                };
                if !entry.waiting || entry.group != group {
                    continue;
                }
                entry.waiting = false;
                entry.woken = true;
                if entry.readable && !entry.queued {
                    entry.queued = true;
                    front.push(sock);
                }
            }
        }
        front.append(&mut self.reads);
        self.reads = front;
    }

    // A round that splits by share. Puts the sockets of the read queue into their group queues, and while bytes
    // to give out in this round (`flows::R`) remain, takes them out one at a time by share, reads each once, and
    // charges the bytes read to the group. The number of buffers one read fills is at most the bytes left in
    // this round divided by the buffer size, rounded up. So a round can go over by less than one buffer. A
    // socket that has been read goes into the next round's read queue, not this round's group queue, so the
    // round covers only what was in the queues at the start. Sockets left in the queues come out first in the
    // next round.
    fn share_round(&mut self) {
        for &sock in &self.reads {
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            if entry.recv.is_none() || !entry.readable {
                entry.queued = false;
                continue;
            }
            // `queued` stays as it is. The socket is now in a group queue.
            self.flows.push(entry.group, sock);
        }
        self.reads.clear();
        #[cfg(test)]
        let mut round = 0;
        #[cfg(test)]
        let mut by_group: Vec<(Group, usize)> = Vec::new();
        self.flows.begin_round();
        while let Some(sock) = self.flows.next() {
            #[cfg(test)]
            super::run::SHARE_POPS.with(|pops| pops.set(pops.get() + 1));
            let Some(entry) = self.table.get_mut(sock.key()) else {
                continue;
            };
            entry.queued = false;
            if entry.recv.is_none() || !entry.readable {
                continue;
            }
            #[cfg(test)]
            let group = entry.group;
            let most = self.flows.left().div_ceil(self.pool.sizes().buffer);
            let read = self.read_one(sock, most);
            self.flows.charge(read);
            #[cfg(test)]
            {
                round += read;
                match by_group.iter_mut().find(|(g, _)| *g == group) {
                    Some((_, bytes)) => *bytes += read,
                    None => by_group.push((group, read)),
                }
            }
            self.queue_read(sock);
        }
        #[cfg(test)]
        super::run::ROUND_BYTES_MAX.with(|max| max.set(max.get().max(round)));
        #[cfg(test)]
        if round >= crate::flows::R {
            super::run::FULL_ROUNDS.with(|full| {
                let (rounds, totals) = &mut *full.borrow_mut();
                *rounds += 1;
                for (group, bytes) in by_group {
                    match totals.iter_mut().find(|(g, _)| *g == group) {
                        Some((_, total)) => *total += bytes,
                        None => totals.push((group, bytes)),
                    }
                }
            });
        }
    }

    /// Reads the socket once and returns the number of bytes read. 0 if nothing was received (blocked, EOF, an
    /// error, or no buffer).
    ///
    /// The number of buffers to fill is `Sizes::read / Sizes::buffer` if the previous read was full, and one
    /// otherwise (also for one-shot receive). That number is reduced to fit within `most` and the number of free
    /// buffers in the shared pool (if the pool is empty, it tries to take one and ends with `ENOBUFS`). A receive
    /// completion is queued for each received buffer in order, up to the last buffer if it is not full. Unused
    /// buffers are returned to the pool.
    fn read_one(&mut self, sock: Sock, most: usize) -> usize {
        let sizes = self.pool.sizes();
        let entry = self.table.get(sock.key()).expect("live socket");
        let group = entry.group;
        let once = entry.recv.as_ref().expect("pending receive").once;
        // The group limit: if no room is left, it waits without reading. The receive continues, and the "worth
        // trying to read" flag stays as it is. With only one group with flow, the limit is the buffer count, so
        // being at the limit means the shared pool is exhausted. In that case it ends with `ENOBUFS` below.
        let limit = self
            .flows
            .limit(group, sizes.count)
            .expect("a socket's group is alive");
        let room = limit.saturating_sub(self.pool.groups().held(group));
        if room == 0 && (self.pool.free() > 0 || self.flows.shared()) {
            let entry = self.table.get_mut(sock.key()).expect("live socket");
            let mut groups = self.pool.groups();
            if !std::mem::take(&mut entry.woken) {
                groups.defer(group);
            }
            groups.block(group);
            entry.waiting = true;
            let slot = group.slot();
            if self.waiting.len() <= slot {
                self.waiting.resize_with(slot + 1, Vec::new);
            }
            self.waiting[slot].push(sock);
            return 0;
        }
        let want = if entry.full && !once {
            sizes.read / sizes.buffer
        } else {
            1
        };
        let want = want.min(most).min(room).min(self.pool.free()).max(1);
        let mut bids = [0u16; MAX_READ_BUFS];
        let Some(first) = self.pool.take() else {
            // The "worth trying to read" flag stays as it is. When re-armed after buffers come back, it reads
            // right away.
            self.pool.groups().defer(group);
            let entry = self.table.get_mut(sock.key()).expect("live socket");
            let recv = entry.take_recv(&mut self.flows).expect("pending receive");
            self.push(recv.token, Completion::Recv(Err(no_buffers()), false));
            return 0;
        };
        bids[0] = first;
        for bid in &mut bids[1..want] {
            *bid = self.pool.take().expect("counted free buffer");
        }
        let bids = &bids[..want];
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        let read = {
            // Each buffer is borrowed separately. The borrow lives only during the read.
            let mut storage: [Option<RefMut<'_, [u8]>>; MAX_READ_BUFS] =
                std::array::from_fn(|_| None);
            let mut slices: [IoSliceMut<'_>; MAX_READ_BUFS] =
                std::array::from_fn(|_| IoSliceMut::new(&mut []));
            for ((held, slice), &bid) in storage.iter_mut().zip(&mut slices).zip(bids) {
                *slice = IoSliceMut::new(held.insert(self.pool.whole_mut(bid)));
            }
            (&entry.stream).read_vectored(&mut slices[..want])
        };
        let total = want * sizes.buffer;
        #[cfg(test)]
        super::run::READS.with(|reads| {
            reads
                .borrow_mut()
                .push((want, *read.as_ref().unwrap_or(&0)))
        });
        let (completion, read) = match read {
            Ok(0) => {
                entry.full = false;
                for &bid in bids {
                    self.pool.give(bid);
                }
                let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                (Some((recv.token, Completion::Recv(Ok(None), false))), 0)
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
                entry.woken = false;
                let recv = entry.recv.as_ref().expect("pending receive");
                let (token, more) = (recv.token, !recv.once);
                if !more {
                    entry.take_recv(&mut self.flows);
                }
                for (at, &bid) in bids.iter().enumerate() {
                    let start = at * sizes.buffer;
                    if start < n {
                        let len = (n - start).min(sizes.buffer);
                        let buf = Buf::new(bid, len, sizes.buffer);
                        self.pool.groups().received(bid, group);
                        self.push(token, Completion::Recv(Ok(Some(buf)), more));
                    } else {
                        self.pool.give(bid);
                    }
                }
                (None, n)
            }
            Err(error) => {
                entry.full = false;
                for &bid in bids {
                    self.pool.give(bid);
                }
                let completion = match error.kind() {
                    ErrorKind::WouldBlock => {
                        entry.readable = false;
                        None
                    }
                    ErrorKind::Interrupted => None,
                    _ => {
                        let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                        Some((recv.token, Completion::Recv(Err(error), false)))
                    }
                };
                (completion, 0)
            }
        };
        if let Some((token, completion)) = completion {
            self.push(token, completion);
        }
        read
    }
}
