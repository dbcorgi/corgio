//! The socket table of the io_uring path: the sockets the runtime owns, the table of requests put in the ring,
//! the queue of completions the runtime finishes on the spot, receive modes, and closing records.
//!
//! **Request table.** Each request put in the ring gets a slot in the request table (`ops`), and its number (slot
//! number and generation) is carried as `user_data`. When a completion comes, the request is found by that
//! number. When a request ends (a completion without `more`), its slot is emptied and the generation goes up, so
//! a late completion of a closed socket does not attach to a new request that reuses the same slot. A multishot
//! request (accept, continuous receive) keeps its slot until its last completion comes.
//!
//! **Completions finished on the spot.** A request made with a dead `Sock`, a `cancel_recv` with no armed
//! receive, a `cancel_recv` of a receive not yet armed, and a `connect` that failed on the spot have no request
//! to send to the kernel. The runtime puts such a completion in a queue (`local`) and puts one `NOP` request in
//! the ring. When the `NOP`'s completion comes, the queued completions are delivered in the order they were
//! put in. `request_turn` puts the same `NOP`. So a completion is always delivered after the request method
//! returns, and waiting does not look at a separate busy flag.
//!
//! **Receiving.** Each group has one receive buffer ring (bgid, `rings`), and a socket's receive is always armed
//! on its own group's buffer ring. Continuous receive is a multishot `RecvMulti`, and one-shot receive is a
//! single `Recv` that selects a buffer. At the end of a round, only as many buffers from the shared pool as will
//! be used are put in a buffer ring ([`Socks::fill_round`]). That fill decides how much is received: with at
//! most one group with flow, as much as was used in the last round; with two or more, `R / buffer size` buffers
//! per round split by share. When a receive ends with `ENOBUFS` because the buffer ring is empty, the handler
//! does not see it, and the receive is re-armed after the fill (the data stays in the socket). It ends with
//! `ENOBUFS` only when even the shared pool is exhausted and the ring cannot be filled. An armed receive stays as
//! it is when the mode changes. As on the poll path, flows are added and removed only where receiving is turned
//! on and off (`recv` and `take_recv`).
//!
//! **Closing.** `close` removes the socket from the table (its number dies), attaches a closing record to the
//! socket's pending requests, and puts in the ring an `AsyncCancel2` that cancels all of the socket's requests
//! and a `Close` that closes the fd. This `Close` is the only place that closes the fd. The last completions of
//! the pending requests are delivered as usual, and when all of them and the completions of the cancel and the
//! close have come, `Done` is delivered. So `Done` is always the socket's last completion.

use super::pool::Pool;
use super::ring::Ring;
use super::rings::RING_ENTRIES;
use crate::buf::{Buf, BufferStats};
use crate::flows::Flows;
use crate::handler::Completion;
use crate::shares::Group;
use crate::slab::{Key, Slab};
use crate::sock::{canceled, no_buffers, not_found, Sock};
use io_uring::types::{CancelBuilder, Fd};
use io_uring::{cqueue, opcode, squeue};
use socket2::{Domain, SockAddr, Socket, Type};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, IntoRawFd, RawFd};
use std::ptr;
use std::rc::Rc;
use std::time::Duration;

/// One completion to deliver to the handler.
pub(crate) struct Finished {
    pub(crate) token: u64,
    pub(crate) completion: Completion,
}

/// What the loop has to do as a result of taking one entry from the completion queue.
pub(crate) enum Reaped {
    /// The loop has nothing to do (a completion to deliver, if any, comes out of [`Socks::pop_ready`]).
    Nothing,
    /// An accept completion of listening socket `at`. `result` is the new fd or a negative errno, and if `more`
    /// is false, the multishot has ended.
    Accept { at: usize, result: i32, more: bool },
    /// The eventfd was read. It is time to look at the message queue.
    Mail,
    /// The turn requested by `request_turn` has come.
    Turn,
}

// One receive request. All its values are copied, so a multishot completion reads it while keeping the slot.
#[derive(Clone, Copy)]
struct RecvOp {
    sock: Sock,
    token: u64,
    // The buffer ring the receive is armed on.
    bgid: u16,
    // The user cancelled it with `cancel_recv`. After the receive ends, `Done(Ok)` of this token is delivered.
    cancel_done: Option<u64>,
    closing: Option<Key>,
}

// One request put in the ring.
enum Op {
    Accept {
        at: usize,
    },
    EventFd,
    Nop,
    Recv(RecvOp),
    Send {
        sock: Sock,
        token: u64,
        bid: u16,
        closing: Option<Key>,
    },
    // The address lives until this request ends (the kernel reads it at submission).
    Connect {
        sock: Sock,
        token: u64,
        _addr: Box<SockAddr>,
        closing: Option<Key>,
    },
    Shutdown {
        sock: Sock,
        token: u64,
        closing: Option<Key>,
    },
    // The user's `cancel_recv`. The receive side (`RecvOp::cancel_done`) delivers the result.
    CancelRecv,
    CancelAll {
        closing: Key,
    },
    Close {
        closing: Key,
    },
}

impl Op {
    // Attaches a closing record to the pending requests of a socket being closed.
    fn set_closing(&mut self, key: Key) {
        match self {
            Op::Recv(RecvOp { closing, .. })
            | Op::Send { closing, .. }
            | Op::Connect { closing, .. }
            | Op::Shutdown { closing, .. } => *closing = Some(key),
            _ => unreachable!("only socket requests are closed with their socket"),
        }
    }
}

struct RecvState {
    token: u64,
    // Whether the receive ends after receiving one buffer.
    once: bool,
    // The receive request armed in the ring. `None` means it is not armed (the buffer ring is empty and it waits
    // for a fill).
    op: Option<Key>,
    // A cancel was put in with `cancel_recv`, and it waits for that request's last completion.
    canceling: bool,
    // A receive re-armed while waiting for the cancel (token, whether it is one-shot). It is armed after the old
    // receive's last completion.
    next: Option<(u64, bool)>,
}

struct Entry {
    stream: TcpStream,
    group: Group,
    recv: Option<RecvState>,
    send: Option<Key>,
    connect: Option<Key>,
    shutdowns: Vec<Key>,
}

impl Entry {
    // Turns off the armed receive. This is the only place that turns receiving off (closing is separate), and if
    // a receive was armed, it removes the group's flow.
    fn take_recv(&mut self, flows: &mut Flows<u16>) -> Option<RecvState> {
        let recv = self.recv.take()?;
        flows.end(self.group);
        Some(recv)
    }
}

// The record of one socket being closed.
struct Closing {
    token: u64,
    // The number of completions not yet come: the last completions of pending requests, the cancel request, and
    // the close request.
    left: usize,
    // The last completions of pending requests and their order (receive, send, connect, write shutdown). When
    // all have come, they are delivered in this order and then `Done` is delivered. The order in which the kernel
    // finishes cancels is not fixed, so they are put in the same order as on the poll path.
    held: Vec<(u8, Finished)>,
    // The result of the close request.
    result: io::Result<()>,
}

// The order in which the completions of a socket being closed are delivered.
const RECV_RANK: u8 = 0;
// A receive re-armed while waiting for `cancel_recv`. It comes after the old receive ends.
const RECV_NEXT_RANK: u8 = 1;
const SEND_RANK: u8 = 2;
const CONNECT_RANK: u8 = 3;
const SHUTDOWN_RANK: u8 = 4;

pub(crate) struct Socks {
    // The first field, so it is dropped first: the request table (connect addresses) and the socket table (open
    // fds) are dropped after all pending requests have ended.
    ring: Ring,
    ops: Slab<Op>,
    table: Slab<Entry>,
    closings: Slab<Closing>,
    pool: Rc<Pool>,
    flows: Flows<u16>,
    // Completions finished on the spot. They move to `ready` when the `NOP`'s completion comes.
    local: VecDeque<Finished>,
    // Completions the loop delivers to the handler.
    ready: VecDeque<Finished>,
    // A `NOP` is pending.
    nop: bool,
    // `request_turn` was called.
    turn: bool,
    // The eventfd with a read armed on it. The read is re-armed each time it ends.
    eventfd: RawFd,
    // The list of buffer rings the fill uses. It is emptied and reused so that it is not allocated every round.
    filling: Vec<u16>,
    // The per-buffer-ring targets used by the share mode fill, and the buffer rings left when the budget runs
    // out. Like `filling`, they are emptied and reused.
    wanted: Vec<(u16, usize)>,
    left: Vec<u16>,
    // Groups whose buffers came back after they were at the limit. At the start of the end-of-round fill, their
    // buffer rings are put in the fill queue.
    returned: Vec<Group>,
}

fn os_error(result: i32) -> io::Error {
    io::Error::from_raw_os_error(-result)
}

fn done(result: i32) -> io::Result<()> {
    if result < 0 {
        Err(os_error(result))
    } else {
        Ok(())
    }
}

impl Socks {
    pub(crate) fn new(ring: Ring, pool: Rc<Pool>) -> Socks {
        Socks {
            ring,
            ops: Slab::new(),
            table: Slab::new(),
            closings: Slab::new(),
            pool,
            flows: Flows::new(),
            local: VecDeque::new(),
            ready: VecDeque::new(),
            nop: false,
            turn: false,
            eventfd: -1,
            filling: Vec::new(),
            wanted: Vec::new(),
            left: Vec::new(),
            returned: Vec::new(),
        }
    }

    pub(crate) fn enters(&self) -> u64 {
        self.ring.enters()
    }

    /// Submits the queued requests and waits ([`Ring::enter`]).
    pub(crate) fn enter(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.ring.enter(timeout)
    }

    // Puts the request in the table and puts it in the ring with its number as `user_data`.
    fn submit(&mut self, op: Op, entry: squeue::Entry) -> Key {
        let key = self.ops.insert(op);
        self.ring.push(entry.user_data(key.as_usize() as u64));
        key
    }

    // Queues a completion finished on the spot, and puts a `NOP` if none is pending.
    fn finish_local(&mut self, token: u64, completion: Completion) {
        self.local.push_back(Finished { token, completion });
        self.arm_nop();
    }

    fn arm_nop(&mut self) {
        if !self.nop {
            self.nop = true;
            self.submit(Op::Nop, opcode::Nop::new().build());
        }
    }

    pub(crate) fn request_turn(&mut self) {
        self.turn = true;
        self.arm_nop();
    }

    /// Arms an 8-byte read on the eventfd. A completion comes when another thread wakes this one.
    pub(crate) fn arm_eventfd(&mut self, eventfd: RawFd) {
        self.eventfd = eventfd;
        let buf = self.ring.wake_buf();
        let entry = opcode::Read::new(Fd(eventfd), buf, 8).build();
        self.submit(Op::EventFd, entry);
    }

    /// Arms a multishot accept on listening socket `at`. Accepted connections are nonblocking and `CLOEXEC`.
    pub(crate) fn accept(&mut self, at: usize, listener: RawFd) {
        let entry = opcode::AcceptMulti::new(Fd(listener))
            .flags(libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK)
            .build();
        self.submit(Op::Accept { at }, entry);
    }

    /// Takes out one completion to deliver.
    pub(crate) fn pop_ready(&mut self) -> Option<Finished> {
        self.ready.pop_front()
    }

    // Decrements the remaining count of a closing record. When everything has come, it puts the held completions
    // in order, then `Done`, into the delivery queue.
    fn close_step(&mut self, key: Key) {
        let closing = self.closings.get_mut(key).expect("live closing record");
        closing.left -= 1;
        if closing.left > 0 {
            return;
        }
        let mut closing = self.closings.remove(key).expect("live closing record");
        // Within the same position in the order, the insertion order is kept (the end of a receive, then the
        // `Done` of the request that cancelled it).
        closing.held.sort_by_key(|(rank, _)| *rank);
        self.ready
            .extend(closing.held.into_iter().map(|(_, finished)| finished));
        self.ready(closing.token, Completion::Done(closing.result));
    }

    fn ready(&mut self, token: u64, completion: Completion) {
        self.ready.push_back(Finished { token, completion });
    }

    // The last completion of a request of a socket being closed (if `closing` is set). The closing record holds
    // it and delivers it in order. Otherwise it goes straight into the delivery queue.
    fn finish(&mut self, closing: Option<Key>, rank: u8, token: u64, completion: Completion) {
        let Some(key) = closing else {
            return self.ready(token, completion);
        };
        let record = self.closings.get_mut(key).expect("live closing record");
        record.held.push((rank, Finished { token, completion }));
        self.close_step(key);
    }

    /// Takes one completion from the completion queue and handles it. `None` if the queue is empty. Completions
    /// to deliver to the handler come out of [`pop_ready`](Socks::pop_ready). `budget` is the number of
    /// completions that can still be delivered in this round (the cap on how many completions finished on the
    /// spot a `NOP` moves).
    pub(crate) fn reap(&mut self, budget: usize) -> Option<Reaped> {
        let entry = self.ring.next()?;
        let (result, flags) = (entry.result(), entry.flags());
        let more = cqueue::more(flags);
        let bid = cqueue::buffer_select(flags);
        let buf_more = cqueue::buffer_more(flags);
        let key = Key::from_usize(entry.user_data() as usize);
        let Some(op) = self.ops.get(key) else {
            debug_assert!(false, "a completion of a finished request");
            return Some(Reaped::Nothing);
        };
        if more {
            // A multishot request keeps its slot.
            return Some(match op {
                Op::Accept { at } => Reaped::Accept {
                    at: *at,
                    result,
                    more,
                },
                Op::Recv(recv) => {
                    let recv = *recv;
                    self.on_recv(key, recv, result, bid, buf_more, false);
                    Reaped::Nothing
                }
                _ => unreachable!("only accept and receive are multishot"),
            });
        }
        let op = self.ops.remove(key).expect("live request");
        Some(match op {
            Op::Accept { at } => Reaped::Accept { at, result, more },
            Op::EventFd => {
                self.arm_eventfd(self.eventfd);
                Reaped::Mail
            }
            Op::Nop => self.on_nop(budget),
            Op::Recv(recv) => {
                self.on_recv(key, recv, result, bid, buf_more, true);
                Reaped::Nothing
            }
            Op::Send {
                sock,
                token,
                bid,
                closing,
            } => {
                // Delivers `Sent` right after turning off "sending" (the loop takes it out right away with
                // `pop_ready`).
                self.pool.end_send(bid);
                if closing.is_none() {
                    self.table.get_mut(sock.key()).expect("live socket").send = None;
                }
                let sent = if result < 0 {
                    Err(os_error(result))
                } else {
                    Ok(result as usize)
                };
                self.finish(closing, SEND_RANK, token, Completion::Sent(sent));
                Reaped::Nothing
            }
            Op::Connect {
                sock,
                token,
                closing,
                ..
            } => {
                let mut connected = done(result);
                if closing.is_none() {
                    let entry = self.table.get_mut(sock.key()).expect("live socket");
                    entry.connect = None;
                    // Turns on `TCP_NODELAY` after connecting (the same as on the poll path).
                    connected = connected.and_then(|()| entry.stream.set_nodelay(true));
                }
                self.finish(closing, CONNECT_RANK, token, Completion::Done(connected));
                Reaped::Nothing
            }
            Op::Shutdown {
                sock,
                token,
                closing,
            } => {
                if closing.is_none() {
                    let entry = self.table.get_mut(sock.key()).expect("live socket");
                    entry.shutdowns.retain(|&k| k != key);
                }
                self.finish(
                    closing,
                    SHUTDOWN_RANK,
                    token,
                    Completion::Done(done(result)),
                );
                Reaped::Nothing
            }
            Op::CancelRecv => Reaped::Nothing,
            Op::CancelAll { closing } => {
                self.close_step(closing);
                Reaped::Nothing
            }
            Op::Close { closing } => {
                self.closings
                    .get_mut(closing)
                    .expect("live closing record")
                    .result = done(result);
                self.close_step(closing);
                Reaped::Nothing
            }
        })
    }

    // The `NOP`'s completion: moves completions finished on the spot into the delivery queue up to the cap, and
    // puts the `NOP` again if any remain.
    fn on_nop(&mut self, budget: usize) -> Reaped {
        self.nop = false;
        for _ in 0..budget.max(1) {
            let Some(finished) = self.local.pop_front() else {
                break;
            };
            self.ready.push_back(finished);
        }
        if !self.local.is_empty() {
            self.arm_nop();
        }
        if std::mem::take(&mut self.turn) {
            Reaped::Turn
        } else {
            Reaped::Nothing
        }
    }

    // Hands the `len`-byte piece of buffer `bid`, carried by a receive completion of buffer ring `bgid`, to the
    // caller and returns the start of that piece. `more` is the completion's `IORING_CQE_F_BUF_MORE`. The buffer
    // ring's counts (`inring`, `used`) are updated only when the kernel has used up that buffer.
    fn consume(&mut self, bgid: u16, bid: u16, len: usize, more: bool) -> usize {
        let rings = &mut self.ring.rings;
        let ring = rings.get_mut(bgid);
        let piece = self.pool.received(bid, bgid, ring.group, len, more);
        match (piece.first, piece.done) {
            (true, false) => ring.partial += 1,
            (false, true) => ring.partial -= 1,
            _ => {}
        }
        if piece.done {
            debug_assert!(
                ring.inring > 0,
                "bgid {bgid}: a buffer done outside the ring"
            );
            ring.inring -= 1;
            ring.used += 1;
            rings.mark(bgid);
            #[cfg(test)]
            super::run::ROUND_BUFS.with(|bufs| bufs.set(bufs.get() + 1));
        }
        piece.start
    }

    // One receive request armed on buffer ring `bgid` has ended. If the buffer ring's group is gone and this was
    // the last receive, the buffer ring is freed. If the group is alive and this was the last receive, the buffer
    // ring is put in the fill queue so that the remaining buffers are withdrawn at the end of the round
    // (`fill_round`; if only buffers partly used under INC remain, they are not withdrawn).
    fn disarm(&mut self, bgid: u16) {
        let ring = self.ring.rings.get_mut(bgid);
        ring.armed -= 1;
        if ring.armed == 0 {
            if ring.retiring {
                self.ring.retire(bgid);
            } else {
                self.ring.rings.mark(bgid);
            }
        }
    }

    // A receive completion. `buf_more` is `IORING_CQE_F_BUF_MORE`, and `last` means the request's last
    // completion. When a multishot receive ends because the completion queue is full, the kernel sends the last
    // completion carrying data without `IORING_CQE_F_MORE` (kernel 6.12 `net.c` 854-888). That data is delivered
    // as usual and the receive is re-armed (below, "One request of a continuous receive has ended").
    fn on_recv(
        &mut self,
        key: Key,
        recv: RecvOp,
        result: i32,
        bid: Option<u16>,
        buf_more: bool,
        last: bool,
    ) {
        let received = match (result, bid) {
            (len, Some(bid)) if len > 0 => {
                let start = self.consume(recv.bgid, bid, len as usize, buf_more);
                let end = start + len as usize;
                // An INC piece cannot be filled further (the kernel writes the following piece).
                let cap = if self.ring.rings.inc() {
                    end
                } else {
                    self.pool.sizes().buffer
                };
                Ok(Some(Buf::piece(bid, start, end, cap)))
            }
            (result, bid) => {
                // A buffer that comes without data is returned right away.
                if let Some(bid) = bid {
                    self.consume(recv.bgid, bid, 0, buf_more);
                    self.pool.give(bid);
                }
                match result {
                    0 => Ok(None),
                    result if result < 0 => Err(os_error(result)),
                    _ => unreachable!("a receive with bytes but no buffer"),
                }
            }
        };
        if last {
            self.disarm(recv.bgid);
        }
        // A socket being closed: its number is already dead, so the received data is not delivered and the buffer
        // is returned. As on the poll path, the receive ends with `ECANCELED` (or with EOF or an error if it ended
        // that way before the cancel arrived). The receive is not re-armed.
        if let Some(closing) = recv.closing {
            let received = match received {
                Ok(Some(buf)) => {
                    self.pool.give(buf.bid);
                    Err(canceled())
                }
                Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => Err(canceled()),
                other => other,
            };
            if !last {
                return;
            }
            let record = self.closings.get_mut(closing).expect("live closing record");
            let ended = Completion::Recv(received, false);
            record.held.push((
                RECV_RANK,
                Finished {
                    token: recv.token,
                    completion: ended,
                },
            ));
            if let Some(token) = recv.cancel_done {
                let finished = Finished {
                    token,
                    completion: Completion::Done(Ok(())),
                };
                record.held.push((RECV_RANK, finished));
            }
            return self.close_step(closing);
        }
        if !last {
            return self.ready(recv.token, Completion::Recv(received, true));
        }
        let entry = self.table.get_mut(recv.sock.key()).expect("live socket");
        let state = entry.recv.as_mut().expect("pending receive");
        debug_assert_eq!(state.op, Some(key));
        // The last completion of a receive cancelled with `cancel_recv`: if it carries data, that is delivered
        // first (received before the cancel), and as on the poll path the receive ends with `ECANCELED`. But if it
        // ended with a socket error before the cancel arrived, it ends with that error. A socket error is cleared
        // once read (kernel `sock_error`), so a re-armed receive would not see it again and would see EOF. EOF and
        // an end because the buffer ring was empty (`ENOBUFS`, the data stays in the socket) are seen again by the
        // re-armed receive. If a receive was re-armed in the meantime, it is armed now.
        if let Some(done_token) = recv.cancel_done {
            let (received, ended) = match received {
                Ok(Some(buf)) => (Some(buf), canceled()),
                Err(error)
                    if !matches!(error.raw_os_error(), Some(libc::ECANCELED | libc::ENOBUFS)) =>
                {
                    (None, error)
                }
                _ => (None, canceled()),
            };
            let recv_state = entry.take_recv(&mut self.flows).expect("pending receive");
            if let Some(buf) = received {
                self.ready(recv.token, Completion::Recv(Ok(Some(buf)), true));
            }
            self.ready(recv.token, Completion::Recv(Err(ended), false));
            self.ready(done_token, Completion::Done(Ok(())));
            if let Some((token, once)) = recv_state.next {
                self.start_recv(recv.sock, token, once);
            }
            return;
        }
        // It ended because the buffer ring was empty (`ENOBUFS`). The data is still in the socket. The handler
        // does not see this; the receive is re-armed after the buffer ring is filled at the end of the round
        // (`fill_round`). Only if even the shared pool is exhausted and the ring cannot be filled does it end
        // with `ENOBUFS`.
        if result == -libc::ENOBUFS {
            state.op = None;
            let rings = &mut self.ring.rings;
            let ring = rings.get_mut(recv.bgid);
            ring.dry = true;
            ring.starved.push(recv.sock);
            rings.mark(recv.bgid);
            return;
        }
        if !state.once && matches!(received, Ok(Some(_))) {
            // One request of a continuous receive has ended (the kernel ended the multishot). Receiving continues.
            state.op = None;
            self.ready(recv.token, Completion::Recv(received, true));
            return self.arm_recv(recv.sock);
        }
        entry.take_recv(&mut self.flows);
        self.ready(recv.token, Completion::Recv(received, false));
    }

    // Arms a receive on the group's buffer ring for a socket with receiving on and no request armed: continuous
    // receive is multishot, and one-shot receive is a `Recv` that receives one buffer. If the buffer ring is
    // empty, it does not arm on the empty ring (that would end with `ENOBUFS` right away) and waits for the fill
    // at the end of the round.
    fn arm_recv(&mut self, sock: Sock) {
        let entry = self.table.get(sock.key()).expect("live socket");
        let recv = entry.recv.as_ref().expect("pending receive");
        debug_assert!(recv.op.is_none());
        let bgid = self.ring.rings.bgid(entry.group);
        if self.ring.rings.get(bgid).inring == 0 {
            self.ring.rings.get_mut(bgid).starved.push(sock);
            self.ring.rings.mark(bgid);
            return;
        }
        let (token, once, fd) = (recv.token, recv.once, entry.stream.as_raw_fd());
        let op = self.recv_request(sock, token, fd, bgid, !once);
        self.ring.rings.get_mut(bgid).armed += 1;
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        entry.recv.as_mut().expect("pending receive").op = Some(op);
    }

    // Puts a receive request on buffer ring `bgid`. `RecvMulti` if `multishot`, otherwise a `Recv` that receives
    // one buffer.
    fn recv_request(
        &mut self,
        sock: Sock,
        token: u64,
        fd: RawFd,
        bgid: u16,
        multishot: bool,
    ) -> Key {
        let entry = if multishot {
            opcode::RecvMulti::new(Fd(fd), bgid).build()
        } else {
            opcode::Recv::new(Fd(fd), ptr::null_mut(), self.pool.sizes().buffer as u32)
                .buf_group(bgid)
                .build()
                .flags(squeue::Flags::BUFFER_SELECT)
        };
        let op = RecvOp {
            sock,
            token,
            bgid,
            cancel_done: None,
            closing: None,
        };
        self.submit(Op::Recv(op), entry)
    }

    /// The fill at the end of a round. Puts buffers from the shared pool into the buffer rings that used buffers
    /// in this round and the buffer rings waiting for re-arming, and re-arms the waiting receives of buffer rings
    /// that got buffers.
    ///
    /// - At most one group with flow: fills each buffer ring up to its target (`GroupRing::target`). It does not
    ///   look at shares or the clock.
    /// - Two or more: puts 1 standby buffer in each buffer ring that has a receive armed but used nothing (not
    ///   charged), then splits the round budget of `R / buffer size` buffers by share, one at a time. Each buffer
    ///   filled charges the buffer size to its group. Re-arms left over because the budget ran short are handled
    ///   in the next round, and that buffer ring gets no standby buffer in the next round (`GroupRing::short`). A
    ///   group's lead in shares carries over across rounds (`Flows::drain`).
    /// - The waiting receives of a buffer ring that got no buffer because the shared pool was exhausted end with
    ///   `ENOBUFS`.
    /// - A buffer ring with no armed receive and no receive waiting for re-arming is not filled, and if buffers
    ///   with no piece handed out remain, they are withdrawn to the free list. A buffer ring with only buffers
    ///   partly used under INC is left as it is (the next receive continues using them). If a withdrawn buffer
    ///   ring cannot be registered again, that error is returned.
    pub(crate) fn fill_round(&mut self) -> io::Result<()> {
        let mut bgids = std::mem::take(&mut self.filling);
        // Looks again at the buffer rings of groups whose buffers came back after they were at the limit, or whose
        // limit went up.
        {
            let mut groups = self.pool.groups();
            if self.flows.take_limit_rose() {
                groups.wake_blocked();
            }
            groups.take_returned(&mut self.returned);
        }
        for group in self.returned.drain(..) {
            let rings = &mut self.ring.rings;
            if let Some(bgid) = rings.bgid_of(group) {
                rings.mark(bgid);
            }
        }
        self.ring.rings.take_dirty(&mut bgids);
        bgids.retain(|&bgid| self.ring.rings.live(bgid));
        let mut withdrawn = Ok(());
        bgids.retain(|&bgid| {
            self.prune_starved(bgid);
            let ring = self.ring.rings.get(bgid);
            if ring.armed > 0 || !ring.starved.is_empty() {
                return true;
            }
            if ring.unreceived() > 0 && withdrawn.is_ok() {
                withdrawn = self.ring.withdraw(bgid);
            }
            let ring = self.ring.rings.get_mut(bgid);
            ring.used = 0;
            ring.dry = false;
            ring.short = false;
            false
        });
        if let Err(error) = withdrawn {
            bgids.clear();
            self.filling = bgids;
            return Err(error);
        }
        #[cfg(test)]
        let refilled_before = super::run::REFILLED.get();
        let mut exhausted = false;
        if self.flows.shared() {
            let mut wanted = std::mem::take(&mut self.wanted);
            for &bgid in &bgids {
                let room = self.room(bgid);
                let ring = self.ring.rings.get(bgid);
                let target = ring.target().min(RING_ENTRIES as usize);
                let allowed = target.min(ring.inring + room);
                // Standby buffer: for a buffer ring with a receive armed that used nothing in the last round. It
                // is outside the budget and not charged. A buffer ring left unfilled because the last round's
                // budget ran out is not idle, so it is excluded. It is put in only within the group's limit.
                let idle = ring.used == 0 && !ring.dry && !ring.short && ring.inring == 0;
                if idle && allowed > 0 && !self.publish(bgid) {
                    exhausted = true;
                }
                if self.ring.rings.get(bgid).inring < allowed {
                    wanted.push((bgid, allowed));
                    self.flows.push(self.ring.rings.get(bgid).group, bgid);
                }
            }
            self.flows.begin_round();
            #[cfg(test)]
            let mut filled: Vec<(Group, usize)> = Vec::new();
            while !exhausted {
                let Some(bgid) = self.flows.next() else {
                    break;
                };
                if !self.publish(bgid) {
                    exhausted = true;
                    break;
                }
                self.flows.charge(self.pool.sizes().buffer);
                #[cfg(test)]
                {
                    let group = self.ring.rings.get(bgid).group;
                    match filled.iter_mut().find(|(g, _)| *g == group) {
                        Some((_, count)) => *count += 1,
                        None => filled.push((group, 1)),
                    }
                }
                let target = wanted
                    .iter()
                    .find(|(b, _)| *b == bgid)
                    .map_or(0, |(_, t)| *t);
                if self.ring.rings.get(bgid).inring < target {
                    self.flows.push(self.ring.rings.get(bgid).group, bgid);
                }
            }
            // What remains when the budget runs out is dropped without charging. The targets are counted anew in
            // the next round.
            let mut left = std::mem::take(&mut self.left);
            self.flows.drain(&mut left);
            // In a round where the budget ran out while buffer rings still wanted filling (a saturated round),
            // collects the number of buffers filled per group.
            #[cfg(test)]
            if self.flows.left() == 0 && !left.is_empty() {
                super::run::FULL_FILLS.with(|full| {
                    let (rounds, totals) = &mut *full.borrow_mut();
                    *rounds += 1;
                    for &(bgid, _) in &wanted {
                        let group = self.ring.rings.get(bgid).group;
                        let count = filled
                            .iter()
                            .find(|(g, _)| *g == group)
                            .map_or(0, |(_, c)| *c);
                        match totals.iter_mut().find(|(g, _)| *g == group) {
                            Some((_, total)) => *total += count,
                            None => totals.push((group, count)),
                        }
                    }
                });
            }
            wanted.clear();
            left.clear();
            self.wanted = wanted;
            self.left = left;
        } else {
            for &bgid in &bgids {
                let room = self.room(bgid);
                let ring = self.ring.rings.get_mut(bgid);
                let target = ring.target().min(RING_ENTRIES as usize);
                let allowed = target.min(ring.inring + room);
                while self.ring.rings.get(bgid).inring < allowed {
                    if !self.publish(bgid) {
                        exhausted = true;
                        break;
                    }
                }
            }
        }
        #[cfg(test)]
        {
            let published = super::run::REFILLED.get() - refilled_before;
            super::run::RING_TOUCHED_MAX.with(|max| max.set(max.get().max(published)));
            if self.flows.shared() {
                super::run::SHARED_FILLS.with(|fills| {
                    let (rounds, buffers) = fills.get();
                    fills.set((rounds + 1, buffers + published));
                });
            }
            let bufs = super::run::ROUND_BUFS.with(|bufs| bufs.replace(0));
            super::run::PER_ROUND_BUFS_MAX.with(|max| max.set(max.get().max(bufs)));
        }
        for &bgid in &bgids {
            // The number of buffers the group can still hold within its limit. 0 means it is at the limit.
            let room = self.room(bgid);
            let ring = self.ring.rings.get_mut(bgid);
            ring.used = 0;
            ring.dry = false;
            if ring.starved.is_empty() {
                continue;
            }
            let starved = std::mem::take(&mut ring.starved);
            if ring.inring > 0 {
                for sock in starved {
                    let waiting = self
                        .table
                        .get(sock.key())
                        .and_then(|entry| entry.recv.as_ref())
                        .is_some_and(|recv| recv.op.is_none());
                    if waiting {
                        #[cfg(test)]
                        super::run::REARMS.with(|count| count.set(count.get() + 1));
                        self.arm_recv(sock);
                    }
                }
            } else if room == 0 && (self.pool.free() > 0 || self.flows.shared()) {
                // The group is at its limit. The receive does not end and keeps waiting. It is looked at again
                // after the group's buffers come back or its limit goes up (`GroupBufs::returned`). Until then
                // this buffer ring is not put in the fill queue. `deferred` counts once per socket when its
                // receive is first deferred: only sockets newly added to the queue are counted.
                let group = ring.group;
                ring.starved = starved;
                let waiting = ring.starved.len().saturating_sub(ring.counted);
                ring.counted = ring.starved.len();
                let mut groups = self.pool.groups();
                groups.block(group);
                for _ in 0..waiting {
                    groups.defer(group);
                }
            } else if (exhausted || room == 0) && self.pool.free() == 0 {
                // The shared pool is exhausted. As currently promised, the receive ends with `ENOBUFS`. This is
                // the end of the round, so putting it straight into the delivery queue would let the loop fall
                // asleep; it is delivered through the `NOP`'s completion.
                ring.counted = 0;
                for sock in starved {
                    let Some(entry) = self.table.get_mut(sock.key()) else {
                        continue;
                    };
                    if entry.recv.as_ref().is_some_and(|recv| recv.op.is_none()) {
                        self.pool.groups().defer(entry.group);
                        let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                        self.finish_local(recv.token, Completion::Recv(Err(no_buffers()), false));
                    }
                }
            } else {
                // Below the limit, but the share mode budget ran out. It is looked at again in the next round (not
                // counted in `deferred`). It is marked so that it gets no standby buffer in that round.
                let rings = &mut self.ring.rings;
                let ring = rings.get_mut(bgid);
                ring.starved = starved;
                ring.short = true;
                rings.mark(bgid);
            }
        }
        bgids.clear();
        self.filling = bgids;
        Ok(())
    }

    // Removes from buffer ring `bgid`'s waiting queue the sockets with no receive to re-arm (closed, receive
    // ended, or already armed). A buffer ring left with only such sockets is withdrawn instead of filled, and is
    // not counted in `deferred` when at the limit. The count at the front (`counted`) is adjusted to the counted
    // sockets that remain.
    fn prune_starved(&mut self, bgid: u16) {
        let table = &self.table;
        let ring = self.ring.rings.get_mut(bgid);
        let (counted, mut index, mut kept) = (ring.counted, 0, 0);
        ring.starved.retain(|sock| {
            let waiting = table
                .get(sock.key())
                .and_then(|entry| entry.recv.as_ref())
                .is_some_and(|recv| recv.op.is_none());
            if waiting && index < counted {
                kept += 1;
            }
            index += 1;
            waiting
        });
        ring.counted = kept;
    }

    // The number of buffers the group of buffer ring `bgid` can still hold within its limit. Buffers handed out
    // by receives and buffers put in the buffer ring are counted together.
    fn room(&self, bgid: u16) -> usize {
        let ring = self.ring.rings.get(bgid);
        let limit = self
            .flows
            .limit(ring.group, self.pool.sizes().count)
            .expect("a live ring's group is alive");
        limit.saturating_sub(self.pool.groups().held(ring.group) + ring.unreceived())
    }

    // Puts one free buffer in buffer ring `bgid`. `false` if the shared pool is empty.
    fn publish(&mut self, bgid: u16) -> bool {
        let published = self.ring.publish(bgid);
        #[cfg(test)]
        if published {
            super::run::REFILLED.with(|count| count.set(count.get() + 1));
        }
        published
    }

    /// Whether buffer rings remain to fill at the end of the round (receives waiting for re-arming, groups whose
    /// buffers came back after being at the limit). If so, the next round runs without waiting.
    pub(crate) fn waiting(&self) -> bool {
        self.ring.rings.pending()
            || self.pool.groups().has_returned()
            || (self.flows.limit_rose() && self.pool.groups().any_blocked())
    }

    // Puts the socket in the table and in the default group.
    fn insert(&mut self, stream: TcpStream) -> Sock {
        let key = self.table.insert(Entry {
            stream,
            group: Group::default(),
            recv: None,
            send: None,
            connect: None,
            shutdowns: Vec::new(),
        });
        self.flows
            .join(Group::default())
            .expect("the default group is alive");
        Sock::from_key(key)
    }

    /// Adds an accepted connection (the caller has turned on `TCP_NODELAY`).
    pub(crate) fn adopt(&mut self, stream: TcpStream) -> Sock {
        self.insert(stream)
    }

    /// Starts a connection. Creating the socket is a synchronous system call, and only the `Connect` request is
    /// put in the ring. Also returns `true` if the socket was put in the table. If it fails on the spot, the
    /// result is a dead number and `Done(Err)`.
    pub(crate) fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool) {
        let socket = Socket::new(
            Domain::for_address(addr),
            Type::STREAM.nonblocking().cloexec(),
            None,
        );
        let socket = match socket {
            Ok(socket) => socket,
            Err(error) => {
                self.finish_local(token, Completion::Done(Err(error)));
                return (Sock::DEAD, false);
            }
        };
        let stream: TcpStream = socket.into();
        let fd = stream.as_raw_fd();
        let sock = self.insert(stream);
        let addr = Box::new(SockAddr::from(addr));
        let entry = opcode::Connect::new(Fd(fd), addr.as_ptr().cast(), addr.len()).build();
        let op = Op::Connect {
            sock,
            token,
            _addr: addr,
            closing: None,
        };
        let op = self.submit(op, entry);
        self.table.get_mut(sock.key()).expect("live socket").connect = Some(op);
        (sock, true)
    }

    pub(crate) fn attach(&mut self, stream: TcpStream) -> io::Result<Sock> {
        stream.set_nonblocking(true)?;
        Ok(self.insert(stream))
    }

    /// Detaches the socket. The second value tells whether its slot was removed from the table.
    pub(crate) fn detach(&mut self, sock: Sock) -> (io::Result<TcpStream>, bool) {
        let Some(entry) = self.table.get(sock.key()) else {
            return (Err(not_found()), false);
        };
        if entry.recv.is_some()
            || entry.send.is_some()
            || entry.connect.is_some()
            || !entry.shutdowns.is_empty()
        {
            let busy = io::Error::new(ErrorKind::ResourceBusy, "socket has a pending request");
            return (Err(busy), false);
        }
        let entry = self.table.remove(sock.key()).expect("live socket");
        self.flows.leave(entry.group);
        (Ok(entry.stream), true)
    }

    pub(crate) fn create_group(&mut self, share: u32) -> io::Result<Group> {
        let group = self.flows.create(share)?;
        if let Err(error) = self.ring.add_group(group) {
            self.flows.remove(group).expect("a new group is empty");
            return Err(error);
        }
        Ok(group)
    }

    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.flows.set_share(group, share)
    }

    pub(crate) fn remove_group(&mut self, group: Group) -> io::Result<()> {
        self.flows.remove(group)?;
        // The group has no sockets. If a receive of a socket being closed remains, the buffer ring is freed after
        // its last completion.
        self.ring.remove_group(group);
        Ok(())
    }

    /// The group's receive buffer metrics. The held count includes the buffers put in the group's buffer ring (a
    /// buffer partly used under INC is counted once). `NotFound` for a dead number.
    pub(crate) fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        let limit = self.flows.limit(group, self.pool.sizes().count)?;
        let unreceived = self
            .ring
            .rings
            .bgid_of(group)
            .map_or(0, |bgid| self.ring.rings.get(bgid).unreceived());
        let groups = self.pool.groups();
        Ok(BufferStats {
            held: groups.held(group) + unreceived,
            limit,
            deferred: groups.deferred(group),
        })
    }

    /// The receive buffer metrics of the whole thread. The held count includes the buffers put in the buffer
    /// rings.
    pub(crate) fn buffer_stats_total(&self) -> BufferStats {
        let (held, deferred) = self.pool.groups().totals();
        BufferStats {
            held: held + self.pool.ringed(),
            limit: self.pool.sizes().count,
            deferred,
        }
    }

    /// Moves the socket to `group`. `ResourceBusy` if a receive is armed (the same as on the poll path).
    pub(crate) fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        let entry = self.table.get_mut(sock.key()).ok_or_else(not_found)?;
        if entry.group == group {
            return Ok(());
        }
        if entry.recv.is_some() {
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
            return self.finish_local(token, Completion::Recv(Err(not_found()), false));
        };
        if let Some(recv) = entry.recv.as_mut() {
            // If it is waiting for the last completion of a receive cancelled with `cancel_recv`, it is armed
            // after that (as on the poll path, it can be re-armed right away).
            assert!(
                recv.canceling && recv.next.is_none(),
                "a receive is already pending on this socket"
            );
            recv.next = Some((token, once));
            return;
        }
        self.start_recv(sock, token, once);
    }

    // Turns receiving on and arms it. The socket must have no receive turned on.
    fn start_recv(&mut self, sock: Sock, token: u64, once: bool) {
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        debug_assert!(entry.recv.is_none());
        entry.recv = Some(RecvState {
            token,
            once,
            op: None,
            canceling: false,
            next: None,
        });
        self.flows.start(entry.group);
        self.arm_recv(sock);
    }

    pub(crate) fn cancel_recv(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get_mut(sock.key()) else {
            return self.finish_local(token, Completion::Done(Err(not_found())));
        };
        let pending = entry
            .recv
            .as_mut()
            .map(|recv| (recv.op, recv.canceling, recv.next.take()));
        let target = match pending {
            // A receive re-armed while waiting for the cancel: it is not armed yet, so it ends on the spot.
            Some((_, true, Some((next, _)))) => {
                self.finish_local(next, Completion::Recv(Err(canceled()), false));
                return self.finish_local(token, Completion::Done(Ok(())));
            }
            // Already cancelled. The receive ends with that cancel.
            Some((_, true, None)) => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                return self.finish_local(token, Completion::Done(Err(none)));
            }
            // A receive that is not armed (the buffer ring is empty and it waits for a fill): it ends on the spot.
            // The socket stays in the waiting queue, but is skipped at re-arming if it has no receive.
            Some((None, false, _)) => {
                let recv = entry.take_recv(&mut self.flows).expect("pending receive");
                self.finish_local(recv.token, Completion::Recv(Err(canceled()), false));
                return self.finish_local(token, Completion::Done(Ok(())));
            }
            Some((Some(target), false, _)) => target,
            None => {
                let none = io::Error::new(ErrorKind::NotFound, "no receive is pending");
                return self.finish_local(token, Completion::Done(Err(none)));
            }
        };
        entry.recv.as_mut().expect("pending receive").canceling = true;
        let Some(Op::Recv(recv)) = self.ops.get_mut(target) else {
            unreachable!("a pending receive has its request");
        };
        recv.cancel_done = Some(token);
        let entry = opcode::AsyncCancel::new(target.as_usize() as u64).build();
        self.submit(Op::CancelRecv, entry);
    }

    pub(crate) fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.finish_local(token, Completion::Sent(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "a send is already pending on this socket"
        );
        let fd = entry.stream.as_raw_fd();
        let ptr = self.pool.start_send(buf);
        let entry = opcode::Send::new(Fd(fd), ptr, buf.len() as u32)
            .flags(libc::MSG_NOSIGNAL)
            .build();
        let op = Op::Send {
            sock,
            token,
            bid: buf.bid,
            closing: None,
        };
        let op = self.submit(op, entry);
        self.table.get_mut(sock.key()).expect("live socket").send = Some(op);
    }

    pub(crate) fn shutdown_write(&mut self, sock: Sock, token: u64) {
        let Some(entry) = self.table.get(sock.key()) else {
            return self.finish_local(token, Completion::Done(Err(not_found())));
        };
        assert!(
            entry.send.is_none(),
            "shutdown_write while a send is pending on this socket"
        );
        let fd = entry.stream.as_raw_fd();
        let entry = opcode::Shutdown::new(Fd(fd), libc::SHUT_WR).build();
        let op = self.submit(
            Op::Shutdown {
                sock,
                token,
                closing: None,
            },
            entry,
        );
        let entry = self.table.get_mut(sock.key()).expect("live socket");
        entry.shutdowns.push(op);
    }

    /// Closes the socket. `true` if it closed the slot of a live socket.
    pub(crate) fn close(&mut self, sock: Sock, token: u64) -> bool {
        let Some(mut entry) = self.table.remove(sock.key()) else {
            self.finish_local(token, Completion::Done(Err(not_found())));
            return false;
        };
        let mut held = Vec::new();
        let mut ops = Vec::new();
        if let Some(recv) = entry.take_recv(&mut self.flows) {
            if let Some((next, _)) = recv.next {
                held.push((
                    RECV_NEXT_RANK,
                    Finished {
                        token: next,
                        completion: Completion::Recv(Err(canceled()), false),
                    },
                ));
            }
            match recv.op {
                Some(op) => ops.push(op),
                // A receive not yet armed ends on the spot as cancelled.
                None => held.push((
                    RECV_RANK,
                    Finished {
                        token: recv.token,
                        completion: Completion::Recv(Err(canceled()), false),
                    },
                )),
            }
        }
        self.flows.leave(entry.group);
        ops.extend(entry.send);
        ops.extend(entry.connect);
        ops.append(&mut entry.shutdowns);
        // The last completions of pending requests, the cancel request, and the close request.
        let left = ops.len() + 2;
        let closing = self.closings.insert(Closing {
            token,
            left,
            held,
            result: Ok(()),
        });
        for op in ops {
            self.ops
                .get_mut(op)
                .expect("a pending request has its entry")
                .set_closing(closing);
        }
        let fd = entry.stream.into_raw_fd();
        // Links them so that the close runs after the cancel ends (`IO_HARDLINK`: the close runs even if the
        // cancel fails because there is nothing to cancel). The cancel that matches by fd must run before the
        // close to find the socket's requests. The two must be in the same submission, so they are put in
        // together.
        let cancel_key = self.ops.insert(Op::CancelAll { closing });
        let close_key = self.ops.insert(Op::Close { closing });
        let cancel = opcode::AsyncCancel2::new(CancelBuilder::fd(Fd(fd)).all())
            .build()
            .flags(squeue::Flags::IO_HARDLINK)
            .user_data(cancel_key.as_usize() as u64);
        let close = opcode::Close::new(Fd(fd))
            .build()
            .user_data(close_key.as_usize() as u64);
        self.ring.push_linked(&[cancel, close]);
        // Whether the cancel and the close went into the same submission queue batch (test build). If they were
        // split, only the close would remain.
        #[cfg(test)]
        if self.ring.sq_len() < 2 {
            super::run::LINK_SPLITS.with(|count| count.set(count.get() + 1));
        }
        true
    }

    /// This thread's ring (test build).
    #[cfg(test)]
    pub(crate) fn ring(&mut self) -> &mut Ring {
        &mut self.ring
    }

    pub(crate) fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.peer_addr()
    }

    pub(crate) fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        let entry = self.table.get(sock.key()).ok_or_else(not_found)?;
        entry.stream.local_addr()
    }
}
