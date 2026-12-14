//! A Redis byte-forwarding proxy. It does not parse the protocol; it only moves bytes both ways between clients
//! and the target server. TLS uses `corgio::tls`.
//!
//! ```sh
//! redis_relay -pair LISTEN=TARGET [-pair ...] -threads N [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats]
//!             [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]]
//!             [-cpus LIST | -auto fill|interleave] [-balance fewest]
//!             [-buffer-size BYTES] [-buffer-memory BYTES]
//! ```
//!
//! `-buffer-size` and `-buffer-memory` are the settings of the same name on `corgio::Builder` (the size of one
//! buffer, and the buffer memory per thread). If not given, the runtime's defaults apply.
//!
//! With the environment variable `REDIS_RELAY_TRACE` set, each connection ended by an error (a failed connect,
//! receive, send, or write shutdown) prints one line to stderr: the connection, the side, and the error with its
//! kind and OS code.
//!
//! A connection consists of two sockets (the client side and the target side) and two directions. The direction
//! of side `s` receives from `socks[s]` and sends to `socks[1 - s]`. Once connected to the target, continuous
//! receives are armed on both sockets, and each received buffer is sent unchanged to the other side. Each socket
//! has only one send, so when the next buffer arrives while sending, that buffer is held and the direction's
//! receive is cancelled. Completions already received before the cancel takes effect (those that could not all
//! be delivered in one round and were pushed to the next round) are also held in the order received. Once the
//! held buffers have all been sent in turn, the receive is re-armed. A cancelled receive is not an error. So the
//! buffers each direction holds are only the one being sent and those received before the cancel took effect.
//!
//! A receive that finds no buffer waits for one in the runtime and needs nothing from the handler.
//!
//! TLS is enabled per side. With `-tls-cert` and `-tls-key`, the client's TLS is terminated here; with
//! `-backend-tls`, the proxy connects to the target over TLS. A side without TLS stays plaintext. On a TLS side,
//! that side's `TlsStream` arms the receive, send, and write shutdown on the socket (the token is that side's
//! receive token), and the handler does not arm receives on that socket. Completions arriving with that token are
//! passed to the stream by kind (`Recv`/`Sent`/`Done`). There are four differences.
//! - The direction receiving from a TLS side reads the plaintext the stream reports into an `alloc`ed buffer and
//!   passes it to the other side like a received buffer. If the direction holds buffers, reading stops. If there
//!   is no buffer, the connection is tried again in `after_completions` once buffers come back.
//! - The direction sending to a TLS side writes the buffer's bytes into the stream and returns buffers fully
//!   accepted. If the stream accepts no more (`WouldBlock`), the buffer is held, the direction's receive stops,
//!   and the rest is written when that stream's send finishes.
//! - Directions are not run until both handshakes have finished.
//! - When the receiving side ends (EOF, or `close_notify` for TLS) and the other side is TLS, `close_write` sends
//!   `close_notify` and FIN. So when both directions have ended and the connection closes, it closes after the
//!   TLS side's remaining ciphertext and write shutdown have all finished. On an error it closes right away.
//!
//! Each connection uses only one timer. Until fully established (the TCP connection to the target and, if
//! enabled, the TLS handshakes on both sides) it is the connect timeout (`-connect-timeout-ms`, default 5000), and
//! after that the idle timeout (`-idle-timeout-s`, default 0 = off). For the idle timeout, only the time of the
//! last activity is recorded each time bytes pass, and when the timer fires it is measured again from that time.
//!
//! When closing a connection, both sockets are closed and the connection's slot is kept until the completions
//! (cancellations) of all armed requests arrive. This is because a buffer that was being sent can be returned
//! only after its `Sent` completion arrives. Once the TLS streams' requests have also all finished (`in_flight` is
//! 0), the streams are split and the ciphertext buffers they held are returned.
//!
//! A token carries the connection slot (24 bits), the slot's generation (21 bits), the request kind (2 bits), and
//! the side (1 bit). Even when a new connection reuses a closed connection's slot, the generation differs, so old
//! completions do not go to the new connection.

use corgio::tls::rustls::pki_types::pem::PemObject;
use corgio::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use corgio::tls::rustls::{ClientConfig, RootCertStore, ServerConfig};
use corgio::tls::{Progress, StartError, TlsStream};
use corgio::{Balance, Builder, Numa, Placement, TimerId};
use corgio::{Buf, Completion, Context, Handler, Sock};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

const CLIENT: usize = 0;
const BACKEND: usize = 1;
// The names of the sides. Used when reporting errors.
const SIDES: [&str; 2] = ["client", "backend"];

// Request kinds.
const RECV: u64 = 0;
const SEND: u64 = 1;
const CONNECT: u64 = 2;
// Close, write shutdown, receive cancel.
const OTHER: u64 = 3;

// The data of a thread's stats timer (`-stats`). A connection's timer carries its slot, which is below 2^24.
const STATS_TIMER: usize = usize::MAX;
// How often a thread records its buffer stats.
const STATS_PERIOD: Duration = Duration::from_secs(1);

const SLOT_BITS: u32 = 24;
const GENERATION_BITS: u32 = 21;

fn token(slot: usize, generation: u32, kind: u64, side: usize) -> u64 {
    (u64::from(generation) << SLOT_BITS | slot as u64) << 3 | kind << 1 | side as u64
}

// (slot, generation, kind, side) from a token.
fn split(token: u64) -> (usize, u32, u64, usize) {
    let side = (token & 1) as usize;
    let kind = token >> 1 & 3;
    let rest = token >> 3;
    let slot = (rest & ((1 << SLOT_BITS) - 1)) as usize;
    let generation = (rest >> SLOT_BITS) as u32;
    (slot, generation, kind, side)
}

// Per-thread counters. Aligned to a 128-byte boundary so they do not share a cache line with another thread's.
#[repr(align(128))]
struct Counters {
    // The number of connections open now.
    conns: AtomicUsize,
    // How many times something was received and passed to the other side. The stats thread reads it and resets it
    // to 0.
    forwards: AtomicU64,
    // Per `-pair`, the time this thread spent running that `-pair`'s connections (nanoseconds). Measured only with
    // `-stats`.
    pair_nanos: Box<[AtomicU64]>,
    // The last value of this thread's receive buffer stats (`Context::buffer_stats`): held count, limit, how many
    // times a receive went into the wait queue, and receives waiting now. Recorded only with `-stats`.
    buffers: [AtomicU64; 4],
}

impl Counters {
    fn new(pairs: usize) -> Counters {
        Counters {
            conns: AtomicUsize::new(0),
            forwards: AtomicU64::new(0),
            pair_nanos: (0..pairs).map(|_| AtomicU64::new(0)).collect(),
            buffers: Default::default(),
        }
    }
}

// The state of one direction (receiving socket → sending socket).
#[derive(Default)]
struct Direction {
    // The buffer being sent.
    sending: Option<Buf>,
    // Buffers received and held while sending, in the order received. Holding a buffer cancels the direction's
    // receive. Completions already received before the cancel (pushed back because they could not all be
    // delivered in one round) also pile up here in turn.
    waiting: VecDeque<Buf>,
    // A receive is armed.
    receiving: bool,
    // A cancel was put in for the armed receive. Cleared when that receive finishes.
    canceling: bool,
    // The receiving side finished sending (EOF).
    eof: bool,
    // A write shutdown was put in on the sending side. This direction is finished.
    done: bool,
}

struct Conn {
    // The number of the listening socket (`-pair`) this connection came in on.
    pair: usize,
    socks: [Sock; 2],
    dirs: [Direction; 2],
    // The TLS stream per side. If absent, that side is plaintext. A stream holds a session and is large, so it is
    // kept separately.
    tls: [Option<Box<TlsStream>>; 2],
    // The target address. Used for reporting when the connection could not be established.
    target: SocketAddr,
    // Connected to the target over TCP.
    connected: bool,
    // Fully established (the TCP connection to the target and, if enabled, the TLS handshakes on both sides).
    // Directions run after that.
    established: bool,
    // An error occurred. Closed when the handler call ends.
    broken: bool,
    // Closing. The slot is freed once the completions of all armed requests arrive.
    closing: bool,
    // The number of requests whose last completion has not arrived yet. Requests a TLS stream put in are counted
    // by the stream (`in_flight`).
    inflight: usize,
    // Whether bytes passed during the current handler call.
    moved: bool,
    last_activity: Instant,
    // The connect timeout until fully established, and the idle timeout after that.
    timer: Option<TimerId>,
}

struct Slot {
    generation: u32,
    conn: Option<Conn>,
}

// The target of one listening socket.
struct Target {
    addr: SocketAddr,
    // The config used to connect to the target over TLS, and the name to verify in the target's certificate. If
    // absent, the connection is plaintext.
    tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
}

// The proxy of one thread. A connection is handled to the end on the thread that accepted it.
struct Relay {
    // Targets by listening socket number.
    targets: Arc<[Target]>,
    // The config used to terminate the client's TLS. If absent, the client side is plaintext.
    client_tls: Option<Arc<ServerConfig>>,
    counters: Arc<[Counters]>,
    slots: Vec<Slot>,
    // Free slots.
    free: Vec<usize>,
    // (slot, generation) of a connection to run again when buffers come back: its TLS stream deferred a send for
    // lack of buffers, or no buffer could be `alloc`ed to read plaintext from it.
    starved: Vec<(usize, u32)>,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
    // Print why a connection ends with an error (`REDIS_RELAY_TRACE`).
    trace: bool,
}

// The live connection a slot and generation point to.
fn find(slots: &mut [Slot], slot: usize, generation: u32) -> Option<&mut Conn> {
    let entry = slots.get_mut(slot)?;
    if entry.generation != generation {
        return None;
    }
    entry.conn.as_mut()
}

// The connection a slot and generation point to, if it is not closing.
fn live(slots: &mut [Slot], slot: usize, generation: u32) -> Option<&mut Conn> {
    find(slots, slot, generation).filter(|conn| !conn.closing)
}

impl Relay {
    // Starts connecting to the target for an accepted client. Once established, both directions start running.
    fn open(&mut self, cx: &mut Context<'_, ()>, listener: usize, client: Sock) {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < 1 << SLOT_BITS, "too many connections");
            self.slots.push(Slot {
                generation: 0,
                conn: None,
            });
            self.slots.len() - 1
        });
        let generation = self.slots[slot].generation;
        let target = self.targets[listener].addr;
        // A connect that failed on the spot has a dead number, and the failure arrives separately as `Done(Err)`.
        let backend = cx.connect(target, token(slot, generation, CONNECT, BACKEND));
        let timer = cx.set_timer_after(self.connect_timeout, slot);
        self.slots[slot].conn = Some(Conn {
            pair: listener,
            socks: [client, backend],
            dirs: Default::default(),
            tls: [None, None],
            target,
            connected: false,
            established: false,
            broken: false,
            closing: false,
            inflight: 1,
            moved: false,
            last_activity: Instant::now(),
            timer: Some(timer),
        });
        self.counters[cx.thread()].conns.fetch_add(1, Relaxed);
        // The client-side TLS starts its handshake without waiting for the connection to the target.
        if let Some(config) = &self.client_tls {
            let started = TlsStream::server(
                client,
                Arc::clone(config),
                &[],
                token(slot, generation, RECV, CLIENT),
            );
            self.begin(cx, slot, generation, CLIENT, started);
        }
    }

    // Arms a receive on side `s`'s socket.
    fn recv(cx: &mut Context<'_, ()>, conn: &mut Conn, slot: usize, generation: u32, s: usize) {
        conn.dirs[s].receiving = true;
        conn.inflight += 1;
        cx.recv(conn.socks[s], token(slot, generation, RECV, s));
    }

    // Sends the buffer of side `s`'s direction to the other side's socket.
    fn send(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        slot: usize,
        generation: u32,
        s: usize,
        buf: Buf,
    ) {
        conn.inflight += 1;
        cx.send(conn.socks[1 - s], &buf, token(slot, generation, SEND, s));
        conn.dirs[s].sending = Some(buf);
    }

    // Passes a received buffer (plaintext) to side `s`'s direction. If the other side is plaintext, sends it, or
    // holds it while sending. If the other side is TLS, puts it after the held buffers and writes to the stream.
    fn forward(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        buf: Buf,
        starved: &mut Vec<(usize, u32)>,
    ) {
        if conn.tls[1 - s].is_some() {
            conn.dirs[s].waiting.push_back(buf);
            Relay::push(cx, conn, (slot, generation), s, starved);
        } else if conn.dirs[s].sending.is_none() {
            Relay::send(cx, conn, slot, generation, s, buf);
        } else {
            conn.dirs[s].waiting.push_back(buf);
        }
    }

    // Writes the buffers held in side `s`'s direction in turn to the other side's TLS stream, and returns buffers
    // fully accepted. Stops when the stream accepts no more. Called again when that stream's send finishes
    // (`on_sent`).
    fn push(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        starved: &mut Vec<(usize, u32)>,
    ) {
        let Some(tls) = conn.tls[1 - s].as_mut() else {
            return;
        };
        let buffers = cx.buffers();
        let waiting = &mut conn.dirs[s].waiting;
        while let Some(buf) = waiting.front_mut() {
            // The borrow is released when the write ends. Returning the buffer while still borrowed panics
            // ("Borrowing" in `Buffers`).
            let written = tls.write(cx, &buffers.bytes(buf));
            match written {
                Ok(n) => {
                    conn.moved = true;
                    buf.advance(n);
                    if buf.is_empty() {
                        let buf = waiting.pop_front().expect("the front buffer");
                        cx.release(buf);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) if is_no_buffers(&e) => return starved.push((slot, generation)),
                Err(_) => return conn.broken = true,
            }
        }
    }

    // If side `s`'s direction has nothing to send and the receiving side has ended, closes the sending side for
    // writing. If the sending side is TLS, `close_write` puts in `close_notify`, and the stream sends the FIN
    // after the remaining ciphertext has all gone out.
    fn finish(
        cx: &mut Context<'_, ()>,
        conn: &mut Conn,
        (slot, generation): (usize, u32),
        s: usize,
        starved: &mut Vec<(usize, u32)>,
    ) {
        let dir = &mut conn.dirs[s];
        if dir.eof && !dir.done && dir.sending.is_none() && dir.waiting.is_empty() {
            dir.done = true;
            match conn.tls[1 - s].as_mut() {
                Some(tls) => match tls.close_write(cx) {
                    Ok(()) => {}
                    Err(e) if is_no_buffers(&e) => starved.push((slot, generation)),
                    Err(_) => conn.broken = true,
                },
                None => {
                    conn.inflight += 1;
                    cx.shutdown_write(conn.socks[1 - s], token(slot, generation, OTHER, s));
                }
            }
        }
    }

    // Starts closing the connection. Closes both sockets and returns the held buffers. A buffer being sent is
    // returned when its completion arrives.
    fn close(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        if conn.closing {
            return;
        }
        conn.closing = true;
        for (s, sock) in conn.socks.into_iter().enumerate() {
            conn.inflight += 1;
            cx.close(sock, token(slot, generation, OTHER, s));
            for buf in conn.dirs[s].waiting.drain(..) {
                cx.release(buf);
            }
        }
        if let Some(timer) = conn.timer.take() {
            cx.cancel_timer(timer);
        }
        self.counters[cx.thread()].conns.fetch_sub(1, Relaxed);
    }

    // One request finished (with `counted`, it is a request the connection counted). If all requests of a closing
    // connection, the TLS streams' included, have finished, returns the ciphertext buffers the streams held and
    // frees the slot.
    fn settle(&mut self, cx: &mut Context<'_, ()>, slot: usize, counted: bool) {
        let entry = &mut self.slots[slot];
        let conn = entry.conn.as_mut().expect("live connection");
        if counted {
            conn.inflight -= 1;
        }
        let idle = conn.tls.iter().flatten().all(|tls| tls.in_flight() == 0);
        if conn.closing && conn.inflight == 0 && idle {
            let conn = entry.conn.take().expect("live connection");
            for tls in conn.tls.into_iter().flatten() {
                let (_sock, _session, held) = tls.into_parts();
                if let Some(buf) = held {
                    cx.release(buf);
                }
            }
            entry.generation = (entry.generation + 1) & ((1 << GENERATION_BITS) - 1);
            self.free.push(slot);
        }
    }

    // The completion of one request of a connection.
    fn on_completed(
        &mut self,
        cx: &mut Context<'_, ()>,
        (slot, generation, kind, s): (usize, u32, u64, usize),
        completion: Completion,
    ) {
        let thread = cx.thread();
        // A connection counts every request it starts, and `settle` frees the slot only after the last of them
        // completed. So a completion always finds its connection.
        let conn = find(&mut self.slots, slot, generation)
            .expect("a completion arrived for a freed connection slot");
        // A completion with a TLS side's receive token belongs to that side's stream. The stream counts that
        // request.
        if kind == RECV && conn.tls[s].is_some() {
            self.on_tls(cx, slot, generation, s, completion);
            self.settle(cx, slot, false);
            return self.check(cx, slot, generation);
        }
        let last = match &completion {
            Completion::Recv(_, more) => !more,
            _ => true,
        };
        let starved = &mut self.starved;
        // Connected to the target over TCP.
        let mut connected = false;
        // The direction that reads plaintext from the TLS stream after this completion.
        let mut pull = None;
        match (kind, completion) {
            (CONNECT, Completion::Done(result)) => match result {
                _ if conn.closing => {}
                Ok(()) => connected = true,
                Err(e) => {
                    eprintln!("connect {}: {e}", conn.target);
                    trace(self.trace, slot, s, "connect", &e);
                    conn.broken = true;
                }
            },
            (RECV, Completion::Recv(result, more)) => {
                if !more {
                    conn.dirs[s].receiving = false;
                    conn.dirs[s].canceling = false;
                }
                match result {
                    Ok(Some(buf)) if conn.closing => cx.release(buf),
                    Ok(Some(buf)) => {
                        conn.moved = true;
                        self.counters[thread].forwards.fetch_add(1, Relaxed);
                        Relay::forward(cx, conn, (slot, generation), s, buf, starved);
                        // It could not be passed on and was held (sending, or the TLS stream accepts no more).
                        // Stops the receive. If already stopped, only piles it up.
                        let dir = &mut conn.dirs[s];
                        if !dir.waiting.is_empty() && more && !dir.canceling {
                            dir.canceling = true;
                            conn.inflight += 1;
                            cx.cancel_recv(conn.socks[s], token(slot, generation, OTHER, s));
                        }
                    }
                    Ok(None) => {
                        conn.dirs[s].eof = true;
                        Relay::finish(cx, conn, (slot, generation), s, starved);
                    }
                    Err(e) if conn.closing || e.kind() == ErrorKind::NotFound => {}
                    // A receive we cancelled because of held buffers. If the held buffers have all been sent in
                    // the meantime, it is re-armed here; otherwise the `Sent` that finishes sending them re-arms
                    // it.
                    Err(e) if is_canceled(&e) => {
                        let dir = &conn.dirs[s];
                        if dir.waiting.is_empty() && dir.sending.is_none() && !dir.eof {
                            Relay::recv(cx, conn, slot, generation, s);
                        }
                    }
                    Err(e) => {
                        trace(self.trace, slot, s, "recv", &e);
                        conn.broken = true;
                    }
                }
            }
            (SEND, Completion::Sent(result)) => {
                let mut buf = conn.dirs[s].sending.take().expect("a send was pending");
                match result {
                    _ if conn.closing => cx.release(buf),
                    Ok(n) => {
                        conn.moved = true;
                        buf.advance(n);
                        if !buf.is_empty() {
                            Relay::send(cx, conn, slot, generation, s, buf);
                        } else {
                            cx.release(buf);
                            if let Some(next) = conn.dirs[s].waiting.pop_front() {
                                Relay::send(cx, conn, slot, generation, s, next);
                            }
                            // If the held buffers have all gone out (one may be sending), re-arms the stopped
                            // receive. If the receiving side is TLS, reads the rest from the stream.
                            let dir = &conn.dirs[s];
                            if dir.waiting.is_empty() && !dir.eof {
                                if conn.tls[s].is_some() {
                                    pull = Some(s);
                                } else if !dir.receiving {
                                    Relay::recv(cx, conn, slot, generation, s);
                                }
                            }
                            Relay::finish(cx, conn, (slot, generation), s, starved);
                        }
                    }
                    Err(e) => {
                        trace(self.trace, slot, s, "send", &e);
                        cx.release(buf);
                        conn.broken = true;
                    }
                }
            }
            (OTHER, Completion::Done(result)) => {
                // If the write shutdown failed, ends the connection. There is nothing to check in the results of
                // receive cancels and closes.
                if let Err(e) = result {
                    if !conn.closing && conn.dirs[s].done {
                        trace(self.trace, slot, s, "shutdown_write", &e);
                        conn.broken = true;
                    }
                }
            }
            (_, completion) => unreachable!("unexpected completion {completion:?}"),
        }
        if last {
            self.settle(cx, slot, true);
        }
        if connected {
            self.connected(cx, slot, generation);
        }
        if let Some(s) = pull {
            self.pull(cx, slot, generation, s);
        }
        self.check(cx, slot, generation);
    }

    // The end of one handler call. Closes if an error occurred, or if both directions have ended and no requests
    // (the TLS streams' included) are armed. If bytes passed, records the time of the last activity.
    fn check(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        // If `close_notify` (and the ciphertext before it) is still left in the session for lack of buffers, does
        // not close. `flush` tries sending again, and if there are no buffers, puts it in `starved` so it is
        // checked again in the round buffers come back. A stream that ended with a send error has nothing more to
        // send, so it does not wait.
        let mut short = false;
        let finished = conn.dirs[CLIENT].done
            && conn.dirs[BACKEND].done
            && conn.inflight == 0
            && conn.tls.iter().flatten().all(|tls| tls.in_flight() == 0)
            && conn
                .tls
                .iter_mut()
                .flatten()
                .all(|tls| match tls.flush(cx) {
                    Ok(()) => true,
                    Err(e) if is_no_buffers(&e) => {
                        short = true;
                        false
                    }
                    Err(e) => e.kind() != ErrorKind::WouldBlock,
                });
        if short {
            self.starved.push((slot, generation));
        }
        if conn.broken || finished {
            return self.close(cx, slot, generation);
        }
        if std::mem::take(&mut conn.moved) && self.idle_timeout.is_some() {
            conn.last_activity = Instant::now();
        }
    }

    // Passes a completion that arrived with side `s`'s TLS stream token to the stream. If closing, only passes it.
    fn on_tls(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        completion: Completion,
    ) {
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        let closing = conn.closing;
        let tls = conn.tls[s].as_mut().expect("a TLS side");
        match completion {
            Completion::Recv(result, _) => match tls.on_recv(cx, result) {
                _ if closing => {}
                Ok(progress) => self.progress(cx, slot, generation, s, progress),
                Err(e) => {
                    if !conn.established {
                        eprintln!("tls {} {}: {e}", SIDES[s], conn.target);
                    }
                    conn.broken = true;
                }
            },
            Completion::Sent(result) => {
                let progress = tls.on_sent(cx, result);
                if !closing {
                    self.progress(cx, slot, generation, s, progress);
                    // This stream's send finished and there is room. Continues running the direction sending to
                    // this side.
                    self.flow(cx, slot, generation, 1 - s);
                }
            }
            Completion::Done(result) => {
                if tls.on_done(cx, result).is_err() && !closing {
                    conn.broken = true;
                }
            }
            // A variant this handler never requests.
            _ => {}
        }
    }

    // Connected to the target over TCP. If connecting to the target over TLS, creates and starts the target-side
    // stream; otherwise checks whether it is fully established.
    fn connected(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        conn.connected = true;
        let backend = conn.socks[BACKEND];
        match self.targets[conn.pair].tls.clone() {
            Some((config, name)) => {
                let tls_token = token(slot, generation, RECV, BACKEND);
                let started = TlsStream::client(backend, config, name, &[], tls_token);
                self.begin(cx, slot, generation, BACKEND, started);
            }
            None => self.ready(cx, slot, generation),
        }
    }

    // Attaches side `s`'s TLS stream and starts it. If it cannot start, closes the connection. The socket
    // `StartError` returns has the same number as the connection's `socks[s]`, so it is closed along with the
    // connection.
    fn begin(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        started: Result<TlsStream, StartError>,
    ) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        let progress = match started {
            Ok(tls) => conn.tls[s].insert(Box::new(tls)).start(cx),
            Err(e) => Err(e.into()),
        };
        match progress {
            Ok(progress) => self.progress(cx, slot, generation, s, progress),
            Err(e) => {
                eprintln!("tls {} {}: {e}", SIDES[s], conn.target);
                conn.broken = true;
            }
        }
    }

    // Follows the progress reported by side `s`'s TLS stream.
    fn progress(
        &mut self,
        cx: &mut Context<'_, ()>,
        slot: usize,
        generation: u32,
        s: usize,
        progress: Progress,
    ) {
        if progress.needs_buffers {
            self.starved.push((slot, generation));
        }
        if progress.established_now {
            self.ready(cx, slot, generation);
        } else if progress.readable {
            self.pull(cx, slot, generation, s);
        }
    }

    // Once connected to the target over TCP and both handshakes have finished, the connection is fully
    // established. Switches the timer to the idle timeout and starts running both directions: arms a receive on a
    // plaintext side, and on a TLS side reads first the plaintext already in the session.
    fn ready(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        let idle_timeout = self.idle_timeout;
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        let handshaking = conn.tls.iter().flatten().any(|tls| tls.is_handshaking());
        if conn.established || !conn.connected || handshaking {
            return;
        }
        conn.established = true;
        if let Some(timer) = conn.timer {
            match idle_timeout {
                Some(idle) => {
                    conn.last_activity = Instant::now();
                    cx.reset_timer(timer, conn.last_activity + idle);
                }
                None => {
                    cx.cancel_timer(timer);
                    conn.timer = None;
                }
            }
        }
        for s in [CLIENT, BACKEND] {
            if conn.tls[s].is_none() {
                Relay::recv(cx, conn, slot, generation, s);
            }
        }
        self.pull(cx, slot, generation, CLIENT);
        self.pull(cx, slot, generation, BACKEND);
    }

    // Reads the plaintext of side `s`'s TLS stream into `alloc`ed buffers and passes it to the other side. Stops
    // when the direction ends up holding buffers, when there is nothing to read (a receive is armed after
    // `resume`), or when the receiving side ends. If there are no buffers, tries again after buffers come back.
    fn pull(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32, s: usize) {
        let thread = cx.thread();
        let buffers = cx.buffers();
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        if !conn.established {
            return;
        }
        while !conn.dirs[s].eof && conn.dirs[s].waiting.is_empty() && !conn.broken {
            let Some(tls) = conn.tls[s].as_mut() else {
                return;
            };
            let Some(mut buf) = cx.alloc() else {
                return self.starved.push((slot, generation));
            };
            let read = tls.read(&mut buffers.spare(&mut buf));
            match read {
                Ok(0) => {
                    cx.release(buf);
                    conn.dirs[s].eof = true;
                    Relay::finish(cx, conn, (slot, generation), s, &mut self.starved);
                }
                Ok(n) => {
                    buf.fill(n);
                    conn.moved = true;
                    self.counters[thread].forwards.fetch_add(1, Relaxed);
                    Relay::forward(cx, conn, (slot, generation), s, buf, &mut self.starved);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    cx.release(buf);
                    match tls.resume(cx) {
                        Ok(progress) => {
                            if progress.needs_buffers {
                                self.starved.push((slot, generation));
                            }
                            if !progress.readable {
                                return;
                            }
                        }
                        Err(_) => conn.broken = true,
                    }
                }
                Err(_) => {
                    cx.release(buf);
                    conn.broken = true;
                }
            }
        }
    }

    // Runs side `s`'s direction again: if the other side is TLS, writes the rest of the held buffers; if no
    // buffers are held, receives more from the receiving side (re-arms the receive for plaintext), or closes for
    // writing if it has ended.
    fn flow(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32, s: usize) {
        let Some(conn) = live(&mut self.slots, slot, generation) else {
            return;
        };
        if !conn.established {
            return;
        }
        Relay::push(cx, conn, (slot, generation), s, &mut self.starved);
        if !conn.dirs[s].waiting.is_empty() {
            return;
        }
        if conn.tls[s].is_some() {
            self.pull(cx, slot, generation, s);
        } else if !conn.dirs[s].receiving && !conn.dirs[s].eof {
            Relay::recv(cx, conn, slot, generation, s);
        }
        if let Some(conn) = live(&mut self.slots, slot, generation) {
            Relay::finish(cx, conn, (slot, generation), s, &mut self.starved);
        }
    }

    // Buffers came back. Lets the TLS streams do the work they deferred for lack of buffers (sends) and runs both
    // directions again.
    fn revive(&mut self, cx: &mut Context<'_, ()>, slot: usize, generation: u32) {
        for s in [CLIENT, BACKEND] {
            let Some(conn) = live(&mut self.slots, slot, generation) else {
                return;
            };
            let Some(tls) = conn.tls[s].as_mut() else {
                continue;
            };
            match tls.resume(cx) {
                Ok(progress) => self.progress(cx, slot, generation, s, progress),
                Err(_) => conn.broken = true,
            }
        }
        self.flow(cx, slot, generation, CLIENT);
        self.flow(cx, slot, generation, BACKEND);
    }
}

// Whether a TLS stream's `write`, `flush`, or `close_write` found no buffer (`ENOBUFS`, `WSAENOBUFS` on Windows).
fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = 10055;
    error.raw_os_error() == Some(code)
}

// Whether it is a receive we cancelled with `cancel_recv` (`ECANCELED`, `ERROR_OPERATION_ABORTED` on Windows).
fn is_canceled(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ECANCELED;
    #[cfg(windows)]
    let code = 995;
    error.raw_os_error() == Some(code)
}

impl Handler for Relay {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, listener: usize, sock: Sock) {
        self.open(cx, listener, sock);
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        eprintln!("accept on listener {listener}: {error}");
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        let parts = split(token);
        // With `-stats`, adds the time taken to that connection's `-pair`.
        let pair = match self.stats {
            true => find(&mut self.slots, parts.0, parts.1).map(|conn| conn.pair),
            false => None,
        };
        let started = pair.map(|_| Instant::now());
        self.on_completed(cx, parts, completion);
        if let (Some(pair), Some(started)) = (pair, started) {
            let nanos = started.elapsed().as_nanos() as u64;
            self.counters[cx.thread()].pair_nanos[pair].fetch_add(nanos, Relaxed);
        }
    }

    // If there are buffers, `resume`s the TLS streams that deferred work for lack of buffers and runs both
    // directions again. If there are no buffers, checks again in the next round (after buffers come back).
    fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
        while cx.free_buffers() > 0 {
            let Some((slot, generation)) = self.starved.pop() else {
                return;
            };
            if live(&mut self.slots, slot, generation).is_none() {
                continue;
            }
            self.revive(cx, slot, generation);
            self.check(cx, slot, generation);
        }
    }

    // A connection's timer fired; `slot` is the connection slot attached when the timer was set. Or, with `-stats`,
    // the thread's stats timer fired: it records the buffer stats. Receives waiting for buffers call nothing in
    // the handler, so only a timer sees them while nothing else happens on the thread.
    fn timer(&mut self, cx: &mut Context<'_, ()>, timer: TimerId, slot: usize) {
        if slot == STATS_TIMER {
            let stats = cx.buffer_stats();
            let values = [
                stats.held as u64,
                stats.limit as u64,
                stats.deferred,
                stats.waiting as u64,
            ];
            let counters = &self.counters[cx.thread()];
            for (slot, value) in counters.buffers.iter().zip(values) {
                slot.store(value, Relaxed);
            }
            cx.set_timer_after(STATS_PERIOD, STATS_TIMER);
            return;
        }
        let Some(entry) = self.slots.get(slot) else {
            return;
        };
        let generation = entry.generation;
        let (connect_timeout, idle_timeout) = (self.connect_timeout, self.idle_timeout);
        let Some(conn) = find(&mut self.slots, slot, generation) else {
            return;
        };
        // Checks by number that the connection in that slot is the one that set this timer.
        if conn.timer != Some(timer) {
            return;
        }
        conn.timer = None;
        if !conn.established {
            eprintln!(
                "connect {}: timed out after {connect_timeout:?}",
                conn.target
            );
            return self.close(cx, slot, generation);
        }
        // The idle timeout. If bytes passed after the timer was set, sets a new one with the deadline measured
        // again from the last activity.
        if let Some(idle) = idle_timeout {
            let deadline = conn.last_activity + idle;
            if deadline > Instant::now() {
                conn.timer = Some(cx.set_timer(deadline, slot));
                return;
            }
        }
        self.close(cx, slot, generation);
    }
}

// Every second, prints the thread count, the connection count per thread, the number of forwards in that second,
// and the time spent per `-pair`. These are values the handler measured on its own calls. It also prints the
// receive buffer stats summed over all threads (held count, limit, times a receive went into the wait queue,
// receives waiting now).
fn stats(counters: &[Counters]) -> ! {
    let pairs = counters[0].pair_nanos.len();
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let conns: Vec<String> = counters
            .iter()
            .map(|c| c.conns.load(Relaxed).to_string())
            .collect();
        let forwards: u64 = counters.iter().map(|c| c.forwards.swap(0, Relaxed)).sum();
        let spent: Vec<u64> = (0..pairs)
            .map(|pair| {
                counters
                    .iter()
                    .map(|c| c.pair_nanos[pair].swap(0, Relaxed))
                    .sum()
            })
            .collect();
        let total = spent.iter().sum::<u64>().max(1) as f64;
        let millis: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 / 1e6))
            .collect();
        let percent: Vec<String> = spent
            .iter()
            .map(|&nanos| format!("{:.1}", nanos as f64 * 100.0 / total))
            .collect();
        let [held, limit, deferred, waiting] = [0, 1, 2, 3].map(|at| {
            counters
                .iter()
                .map(|c| c.buffers[at].load(Relaxed))
                .sum::<u64>()
        });
        eprintln!(
            "stats threads={} conns={} forwards={} handler_ms={} handler_pct={} \
             buffers={held}/{limit}/{deferred}/{waiting}",
            counters.len(),
            conns.join(","),
            forwards,
            millis.join(","),
            percent.join(","),
        );
    }
}

struct Args {
    // (listen address, target address)
    pairs: Vec<(String, String)>,
    threads: usize,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
    // The PEM files of the certificate chain and private key presented when terminating the client's TLS.
    tls: Option<(String, String)>,
    // The PEM file of the certificate authority to trust when connecting to the target over TLS, and the name to
    // verify in the target's certificate. Without a name, the host part of the target address is used.
    backend_tls: Option<(String, Option<String>)>,
    placement: Placement,
    balance: Balance,
    // `Builder::buffer_size`, `Builder::buffer_memory`. If absent, the runtime's defaults apply.
    buffer_size: Option<usize>,
    buffer_memory: Option<usize>,
}

fn usage() -> ! {
    eprintln!(
        "usage: redis_relay -pair LISTEN=TARGET [-pair ...] -threads N \
         [-connect-timeout-ms MS] [-idle-timeout-s S] [-stats] \
         [-tls-cert FILE -tls-key FILE] [-backend-tls -backend-ca FILE [-backend-name NAME]] \
         [-cpus LIST | -auto fill|interleave] [-balance fewest] \
         [-buffer-size BYTES] [-buffer-memory BYTES]\n\
         -stats: every second, per -pair in the order given, handler_ms = time the handler spent on \
         that pair's connections summed over all threads, handler_pct = its part of the total, \
         buffers = held/limit/deferred/waiting receive buffers summed over all threads\n\
         -cpus: comma-separated CPU numbers (e.g. 0,1,2,3); thread i is pinned to the i-th CPU\n\
         -auto: pin threads on CPUs chosen from the machine topology, NUMA nodes filled one by one \
         (fill) or taken in turn (interleave)\n\
         -balance fewest: hand each accepted connection to the thread with the fewest sockets \
         (default: threads in turn)\n\
         -buffer-size: bytes of one buffer, a power of two (default: the runtime's)\n\
         -buffer-memory: bytes of buffer memory per thread (default: the runtime's)"
    );
    std::process::exit(2)
}

// Reads the `-pair` value `LISTEN=TARGET` as (listen address, target address). `None` if the value does not
// match.
fn pair_arg(value: &str) -> Option<(String, String)> {
    match value.split_once('=') {
        Some((listen, target)) if !listen.is_empty() && !target.is_empty() => {
            Some((listen.to_string(), target.to_string()))
        }
        _ => None,
    }
}

fn parse() -> Args {
    fn number(value: Option<String>) -> u64 {
        value
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| usage())
    }
    // Reads one value.
    fn text(value: Option<String>) -> Option<String> {
        Some(value.unwrap_or_else(|| usage()))
    }
    fn cpu_list(value: Option<String>) -> Vec<usize> {
        value
            .and_then(|s| s.split(',').map(|n| n.parse().ok()).collect())
            .unwrap_or_else(|| usage())
    }
    fn numa(value: Option<String>) -> Numa {
        match value.as_deref() {
            Some("fill") => Numa::Fill,
            Some("interleave") => Numa::Interleave,
            _ => usage(),
        }
    }
    let mut pairs = Vec::new();
    let mut threads = None;
    let mut connect_timeout_ms = 5000;
    let mut idle_timeout_s = 0;
    let mut stats = false;
    let (mut tls_cert, mut tls_key) = (None, None);
    let (mut backend_tls, mut backend_ca, mut backend_name) = (false, None, None);
    let mut placement = Placement::Unpinned;
    let mut balance = Balance::RoundRobin;
    let (mut buffer_size, mut buffer_memory) = (None, None);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-pair" => {
                let value = args.next().unwrap_or_else(|| usage());
                pairs.push(pair_arg(&value).unwrap_or_else(|| usage()));
            }
            "-threads" => threads = args.next().and_then(|s| s.parse().ok()).filter(|&n| n >= 1),
            "-connect-timeout-ms" => connect_timeout_ms = number(args.next()),
            "-idle-timeout-s" => idle_timeout_s = number(args.next()),
            "-stats" => stats = true,
            "-tls-cert" => tls_cert = text(args.next()),
            "-tls-key" => tls_key = text(args.next()),
            "-backend-tls" => backend_tls = true,
            "-backend-ca" => backend_ca = text(args.next()),
            "-backend-name" => backend_name = text(args.next()),
            "-cpus" | "-auto" if placement != Placement::Unpinned => usage(),
            "-cpus" => placement = Placement::Cpus(cpu_list(args.next())),
            "-auto" => placement = Placement::Auto(numa(args.next())),
            "-balance" => match args.next().as_deref() {
                Some("fewest") => balance = Balance::FewestSources,
                _ => usage(),
            },
            "-buffer-size" => buffer_size = Some(number(args.next()) as usize),
            "-buffer-memory" => buffer_memory = Some(number(args.next()) as usize),
            _ => usage(),
        }
    }
    // The certificate and key must be given together.
    let tls = match (tls_cert, tls_key) {
        (Some(cert), Some(key)) => Some((cert, key)),
        (None, None) => None,
        _ => usage(),
    };
    // Verifying the target's certificate requires a certificate authority to trust. The other two are used only
    // with -backend-tls.
    let backend_tls = match (backend_tls, backend_ca, backend_name) {
        (true, Some(ca), name) => Some((ca, name)),
        (false, None, None) => None,
        _ => usage(),
    };
    match threads {
        Some(threads) if !pairs.is_empty() && connect_timeout_ms >= 1 => Args {
            pairs,
            threads,
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            idle_timeout: (idle_timeout_s > 0).then(|| Duration::from_secs(idle_timeout_s)),
            stats,
            tls,
            backend_tls,
            placement,
            balance,
            buffer_size,
            buffer_memory,
        },
        _ => usage(),
    }
}

// Resolves the address once and uses the first address.
fn resolve(addr: &str) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "no address"))
}

// Joins with commas the CPU each thread is actually pinned to. `-` for an unpinned thread, `none` if no thread is
// pinned.
fn pinned(cpus: &[Option<usize>]) -> String {
    if cpus.iter().all(Option::is_none) {
        return "none".to_string();
    }
    cpus.iter()
        .map(|cpu| cpu.map_or("-".to_string(), |cpu| cpu.to_string()))
        .collect::<Vec<_>>()
        .join(",")
}

// A buffer setting as the startup line shows it: the bytes given, or `default` when the runtime's default applies.
fn bytes_or_default(bytes: Option<usize>) -> String {
    bytes.map_or("default".to_string(), |bytes| bytes.to_string())
}

// An InvalidData error with the file name attached.
fn invalid(path: &str, error: impl std::fmt::Display) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, format!("{path}: {error}"))
}

// Reads all certificates in a PEM file.
fn certificates(path: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_file_iter(path)
        .and_then(|certificates| certificates.collect::<Result<Vec<_>, _>>())
        .map_err(|e| invalid(path, e))?;
    match certificates.is_empty() {
        true => Err(invalid(path, "no certificate")),
        false => Ok(certificates),
    }
}

// The config for terminating the client's TLS: the certificate chain to present and its private key.
fn server_config(cert: &str, key: &str) -> io::Result<Arc<ServerConfig>> {
    let chain = certificates(cert)?;
    let private_key = PrivateKeyDer::from_pem_file(key).map_err(|e| invalid(key, e))?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, private_key)
        .map_err(|e| invalid(cert, e))?;
    Ok(Arc::new(config))
}

// The config for connecting to the target over TLS: trusts only the certificate authority in this file.
fn client_config(ca: &str) -> io::Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(ca)? {
        roots.add(certificate).map_err(|e| invalid(ca, e))?;
    }
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

// The name to verify in the target's certificate. If not given separately, the host part of the target address
// ("host:port").
fn backend_name(target: &str, name: Option<&str>) -> io::Result<ServerName<'static>> {
    let host = match name {
        Some(name) => name,
        None => {
            let host = target.rsplit_once(':').map_or(target, |(host, _port)| host);
            // An IPv6 address is wrapped in brackets, as in "[::1]:6379".
            host.trim_start_matches('[').trim_end_matches(']')
        }
    };
    ServerName::try_from(host.to_string()).map_err(|e| invalid(host, e))
}

// Creates the proxy of one thread.
fn relay(
    targets: &Arc<[Target]>,
    client_tls: &Option<Arc<ServerConfig>>,
    counters: &Arc<[Counters]>,
    connect_timeout: Duration,
    idle_timeout: Option<Duration>,
    stats: bool,
    trace: bool,
) -> Relay {
    Relay {
        targets: Arc::clone(targets),
        client_tls: client_tls.clone(),
        counters: Arc::clone(counters),
        slots: Vec::new(),
        free: Vec::new(),
        starved: Vec::new(),
        connect_timeout,
        idle_timeout,
        stats,
        trace,
    }
}

// Prints why connection `slot` ends with an error on side `s`, if `on`.
fn trace(on: bool, slot: usize, s: usize, what: &str, e: &io::Error) {
    if on {
        let (kind, code) = (e.kind(), e.raw_os_error());
        eprintln!(
            "redis_relay trace: conn {slot} {} {what}: {kind:?} os {code:?}: {e}",
            SIDES[s]
        );
    }
}

fn main() -> io::Result<()> {
    let args = parse();
    let client_tls = match &args.tls {
        Some((cert, key)) => Some(server_config(cert, key)?),
        None => None,
    };
    let backend_tls = match &args.backend_tls {
        Some((ca, name)) => Some((client_config(ca)?, name.as_deref())),
        None => None,
    };
    let mut builder = Builder::new()
        .threads(args.threads)
        .placement(args.placement.clone())
        .balance(args.balance);
    if let Some(bytes) = args.buffer_size {
        builder = builder.buffer_size(bytes);
    }
    if let Some(bytes) = args.buffer_memory {
        builder = builder.buffer_memory(bytes);
    }
    let mut targets = Vec::with_capacity(args.pairs.len());
    for (listen, target) in &args.pairs {
        builder = builder.listen(resolve(listen)?);
        let tls = match &backend_tls {
            Some((config, name)) => Some((Arc::clone(config), backend_name(target, *name)?)),
            None => None,
        };
        let addr = resolve(target)?;
        targets.push(Target { addr, tls });
    }
    let targets: Arc<[Target]> = targets.into();
    let counters: Arc<[Counters]> = (0..args.threads)
        .map(|_| Counters::new(targets.len()))
        .collect();
    let runtime = {
        let (targets, counters) = (Arc::clone(&targets), Arc::clone(&counters));
        let (connect_timeout, idle_timeout, stats) =
            (args.connect_timeout, args.idle_timeout, args.stats);
        let trace = std::env::var_os("REDIS_RELAY_TRACE").is_some();
        builder.start(move |cx| {
            if stats {
                cx.set_timer_after(STATS_PERIOD, STATS_TIMER);
            }
            relay(
                &targets,
                &client_tls,
                &counters,
                connect_timeout,
                idle_timeout,
                stats,
                trace,
            )
        })?
    };
    for (addr, target) in runtime.local_addrs().iter().zip(targets.iter()) {
        eprintln!(
            "redis_relay threads={} listen={addr} target={} \
             connect_timeout={:?} idle_timeout={:?} client_tls={} backend_tls={} cpus={} \
             balance={:?} buffer_size={} buffer_memory={}",
            args.threads,
            target.addr,
            args.connect_timeout,
            args.idle_timeout,
            args.tls.is_some(),
            target.tls.is_some(),
            pinned(runtime.cpus()),
            args.balance,
            bytes_or_default(args.buffer_size),
            bytes_or_default(args.buffer_memory),
        );
    }
    if args.stats {
        std::thread::spawn(move || stats(&counters));
    }
    runtime.join()
}

// Runs this proxy end to end without a real Redis, against a fake target (a TCP server) started inside the test.
#[cfg(test)]
mod tests {
    use super::*;
    use corgio::tls::rustls::{ClientConnection, ServerConnection, StreamOwned};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    const TIMEOUT: Duration = Duration::from_secs(10);
    const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";
    const PONG: &[u8] = b"+PONG\r\n";
    const GET: &[u8] = b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n";
    // A value larger than a buffer. It is moved in several pieces.
    const VALUE_LEN: usize = 1024 * 1024;

    fn start(target: SocketAddr) -> corgio::Runtime<()> {
        start_on(target, 2)
    }

    fn start_on(target: SocketAddr, threads: usize) -> corgio::Runtime<()> {
        start_pairs(&[target], threads)
    }

    // Starts with one target per `-pair`. The same as what main builds, with `-stats` off.
    fn start_pairs(pairs: &[SocketAddr], threads: usize) -> corgio::Runtime<()> {
        let targets: Vec<Target> = pairs
            .iter()
            .map(|&addr| Target { addr, tls: None })
            .collect();
        start_targets(targets, None, threads, false)
    }

    // Starts with the target and the client-side TLS config. The same as what main builds, with `-stats` off and
    // `REDIS_RELAY_TRACE` as `trace`.
    fn start_targets(
        targets: Vec<Target>,
        client_tls: Option<Arc<ServerConfig>>,
        threads: usize,
        trace: bool,
    ) -> corgio::Runtime<()> {
        let targets: Arc<[Target]> = targets.into();
        let counters: Arc<[Counters]> =
            (0..threads).map(|_| Counters::new(targets.len())).collect();
        let mut builder = Builder::new().threads(threads);
        for _ in targets.iter() {
            builder = builder.listen("127.0.0.1:0".parse().unwrap());
        }
        builder
            .start(move |_cx| {
                relay(
                    &targets,
                    &client_tls,
                    &counters,
                    TIMEOUT,
                    None,
                    false,
                    trace,
                )
            })
            .unwrap()
    }

    fn value(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[derive(Debug, PartialEq)]
    enum Seen {
        Request(Vec<u8>),
        Closed(Vec<u8>),
    }

    fn backend(listener: TcpListener, seen: mpsc::Sender<Seen>) {
        backend_on(listener, None, VALUE_LEN, seen);
    }

    // A fake target: answers PING with PONG and GET with a `len`-byte value, reads until the peer finishes
    // sending, then finishes too. With `tls`, it accepts over TLS.
    fn backend_on(
        listener: TcpListener,
        tls: Option<Arc<ServerConfig>>,
        len: usize,
        seen: mpsc::Sender<Seen>,
    ) {
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut conn = match tls {
            Some(config) => End::Server(Box::new(StreamOwned::new(
                ServerConnection::new(config).unwrap(),
                stream,
            ))),
            None => End::Plain(stream),
        };
        let mut request = vec![0; PING.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        conn.write_all(PONG).unwrap();

        let mut request = vec![0; GET.len()];
        conn.read_exact(&mut request).unwrap();
        seen.send(Seen::Request(request)).unwrap();
        let value = value(len);
        conn.write_all(format!("${}\r\n", value.len()).as_bytes())
            .unwrap();
        conn.write_all(&value).unwrap();
        conn.write_all(b"\r\n").unwrap();

        let mut rest = Vec::new();
        conn.read_to_end(&mut rest).unwrap();
        seen.send(Seen::Closed(rest)).unwrap();
        conn.close_write();
    }

    #[test]
    fn requests_and_replies_pass_through_and_a_client_close_reaches_the_backend() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = start(listener.local_addr().unwrap());
        let (seen, seen_by_backend) = mpsc::channel();
        thread::spawn(move || backend(listener, seen));
        let recv = || seen_by_backend.recv_timeout(TIMEOUT).unwrap();

        let mut client =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();

        client.write_all(PING).unwrap();
        assert_eq!(recv(), Seen::Request(PING.to_vec()));
        let mut reply = vec![0; PONG.len()];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, PONG);

        client.write_all(GET).unwrap();
        assert_eq!(recv(), Seen::Request(GET.to_vec()));
        let value = value(VALUE_LEN);
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        let mut reply = vec![0; expected.len()];
        client.read_exact(&mut reply).unwrap();
        assert!(reply == expected, "the large reply differs from the value");

        // When the client closes, the proxy closes sending on the target side.
        drop(client);
        assert_eq!(recv(), Seen::Closed(Vec::new()));

        runtime.stop();
        runtime.join().unwrap();
    }

    // One end of a connection: plaintext, TLS client, TLS server.
    enum End {
        Plain(std::net::TcpStream),
        Client(Box<StreamOwned<ClientConnection, std::net::TcpStream>>),
        Server(Box<StreamOwned<ServerConnection, std::net::TcpStream>>),
    }

    impl Read for End {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self {
                End::Plain(stream) => stream.read(buf),
                End::Client(stream) => stream.read(buf),
                End::Server(stream) => stream.read(buf),
            }
        }
    }

    impl Write for End {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match self {
                End::Plain(stream) => stream.write(buf),
                End::Client(stream) => stream.write(buf),
                End::Server(stream) => stream.write(buf),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match self {
                End::Plain(stream) => stream.flush(),
                End::Client(stream) => stream.flush(),
                End::Server(stream) => stream.flush(),
            }
        }
    }

    impl End {
        // Finishes sending. Plaintext sends FIN; TLS sends close_notify.
        fn close_write(&mut self) {
            match self {
                End::Plain(stream) => stream.shutdown(std::net::Shutdown::Write).unwrap(),
                End::Client(stream) => {
                    stream.conn.send_close_notify();
                    stream.flush().unwrap();
                }
                End::Server(stream) => {
                    stream.conn.send_close_notify();
                    stream.flush().unwrap();
                }
            }
        }
    }

    // Standard base64 (with padding).
    fn base64(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut text = String::new();
        for chunk in bytes.chunks(3) {
            let n = chunk
                .iter()
                .enumerate()
                .fold(0u32, |n, (at, &byte)| n | u32::from(byte) << (16 - 8 * at));
            for at in 0..4 {
                match at <= chunk.len() {
                    true => text.push(ALPHABET[(n >> (18 - 6 * at) & 63) as usize] as char),
                    false => text.push('='),
                }
            }
        }
        text
    }

    // Wraps DER in PEM text.
    fn pem(label: &str, der: &[u8]) -> String {
        let body = base64(der);
        let lines: Vec<&str> = body
            .as_bytes()
            .chunks(64)
            .map(|line| std::str::from_utf8(line).unwrap())
            .collect();
        format!(
            "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
            lines.join("\n")
        )
    }

    // Keeps one certificate authority the test created and one `localhost` certificate it signed as PEM files.
    // Deletes the files when dropped.
    struct Pem {
        ca: std::path::PathBuf,
        cert: std::path::PathBuf,
        key: std::path::PathBuf,
        ca_der: CertificateDer<'static>,
        cert_der: CertificateDer<'static>,
        key_der: Vec<u8>,
    }

    impl Pem {
        fn new() -> Pem {
            use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let serial = SERIAL.fetch_add(1, Relaxed);
            let ca_key = KeyPair::generate().unwrap();
            let mut ca = CertificateParams::new(Vec::new()).unwrap();
            ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            let name = format!("redis_relay test ca {serial}");
            ca.distinguished_name.push(DnType::CommonName, name);
            let ca_der = ca.self_signed(&ca_key).unwrap().der().clone();
            let issuer = Issuer::new(ca, ca_key);
            let key = KeyPair::generate().unwrap();
            let leaf = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            let cert_der = leaf.signed_by(&key, &issuer).unwrap().der().clone();
            let key_der = key.serialize_der();
            let base =
                std::env::temp_dir().join(format!("redis_relay_{}_{serial}", std::process::id()));
            let path = |suffix: &str| {
                base.with_file_name(format!(
                    "{}_{suffix}.pem",
                    base.file_name().unwrap().to_str().unwrap()
                ))
            };
            let (ca, cert, key) = (path("ca"), path("cert"), path("key"));
            std::fs::write(&ca, pem("CERTIFICATE", &ca_der)).unwrap();
            std::fs::write(&cert, pem("CERTIFICATE", &cert_der)).unwrap();
            std::fs::write(&key, pem("PRIVATE KEY", &key_der)).unwrap();
            Pem {
                ca,
                cert,
                key,
                ca_der,
                cert_der,
                key_der,
            }
        }

        // The config the fake target presents.
        fn backend_config(&self) -> Arc<ServerConfig> {
            let key = PrivateKeyDer::try_from(self.key_der.clone()).unwrap();
            let config = ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![self.cert_der.clone()], key)
                .unwrap();
            Arc::new(config)
        }

        // The config with which the test client trusts only this certificate authority.
        fn client_config(&self) -> Arc<ClientConfig> {
            let mut roots = RootCertStore::empty();
            roots.add(self.ca_der.clone()).unwrap();
            let config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            Arc::new(config)
        }
    }

    impl Drop for Pem {
        fn drop(&mut self) {
            for path in [&self.ca, &self.cert, &self.key] {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    // The GET value for the TLS variants. Larger than a buffer, so it is moved in several pieces.
    const TLS_VALUE_LEN: usize = 300 * 1000;

    // PING/PONG and a GET of a 300 KB value pass byte for byte; when the client finishes sending it reaches the
    // target, and when the target finishes it reaches the client. `client_tls` makes the client side TLS, and
    // `backend_tls` the target side. Certificates are kept as PEM files and read with the same functions as main
    // (`server_config`, `client_config`, `backend_name`).
    fn tls_round_trip(client_tls: bool, backend_tls: bool) {
        let pem = Pem::new();
        let path = |path: &std::path::Path| path.to_str().unwrap().to_string();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let tls = backend_tls.then(|| {
            let config = client_config(&path(&pem.ca)).unwrap();
            (
                config,
                backend_name(&addr.to_string(), Some("localhost")).unwrap(),
            )
        });
        let target = Target { addr, tls };
        let accepting =
            client_tls.then(|| server_config(&path(&pem.cert), &path(&pem.key)).unwrap());
        let runtime = start_targets(vec![target], accepting, 2, false);
        let (seen, seen_by_backend) = mpsc::channel();
        let backend_config = backend_tls.then(|| pem.backend_config());
        let backend =
            thread::spawn(move || backend_on(listener, backend_config, TLS_VALUE_LEN, seen));
        let recv = || seen_by_backend.recv_timeout(TIMEOUT).unwrap();

        let stream =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(TIMEOUT)).unwrap();
        let mut client = match client_tls {
            true => {
                let name = ServerName::try_from("localhost").unwrap();
                let conn = ClientConnection::new(pem.client_config(), name).unwrap();
                End::Client(Box::new(StreamOwned::new(conn, stream)))
            }
            false => End::Plain(stream),
        };

        client.write_all(PING).unwrap();
        assert_eq!(recv(), Seen::Request(PING.to_vec()));
        let mut reply = vec![0; PONG.len()];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, PONG);

        client.write_all(GET).unwrap();
        assert_eq!(recv(), Seen::Request(GET.to_vec()));
        let value = value(TLS_VALUE_LEN);
        let mut expected = format!("${}\r\n", value.len()).into_bytes();
        expected.extend_from_slice(&value);
        expected.extend_from_slice(b"\r\n");
        let mut reply = vec![0; expected.len()];
        client.read_exact(&mut reply).unwrap();
        assert!(reply == expected, "the large reply differs from the value");

        // When the client finishes sending, the proxy finishes sending on the target side (close_notify for TLS).
        // When the target finishes, it finishes the client side too.
        client.close_write();
        assert_eq!(recv(), Seen::Closed(Vec::new()));
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        backend.join().unwrap();

        runtime.stop();
        runtime.join().unwrap();
    }

    // Checks the backpressure and closing order of the code that runs directions when both sides are TLS.
    #[test]
    fn tls_on_both_sides_passes_bytes_and_closes() {
        tls_round_trip(true, true);
    }

    // TLS is enabled per side: the variant with only the client side on TLS.
    #[test]
    fn tls_on_the_client_side_only() {
        tls_round_trip(true, false);
    }

    // TLS is enabled per side: the variant with only the target side on TLS.
    #[test]
    fn tls_on_the_backend_side_only() {
        tls_round_trip(false, true);
    }

    // A target that sends back what it receives unchanged. One thread per connection. Its connections have fixed
    // buffers (`bound_buffers`).
    fn echo_backend() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { return };
                bound_buffers(&conn);
                thread::spawn(move || {
                    let (mut reader, mut writer) = (&conn, &conn);
                    let _ = io::copy(&mut reader, &mut writer);
                    let _ = conn.shutdown(std::net::Shutdown::Write);
                });
            }
        });
        addr
    }

    // Sends `len` bytes over one connection, receives them back, and checks that every byte matches. Writing and
    // reading borrow the same socket on two threads (no extra fd from `try_clone`).
    fn round_trip(
        stream: std::net::TcpStream,
        seed: usize,
        len: usize,
        timeout: Duration,
    ) -> Result<(), String> {
        let payload: Vec<u8> = (0..len).map(|i| ((i * 7 + seed) % 251) as u8).collect();
        stream.set_read_timeout(Some(timeout)).unwrap();
        stream.set_write_timeout(Some(timeout)).unwrap();
        let mut echoed = Vec::with_capacity(len);
        let (written, read) = thread::scope(|scope| {
            let writing = scope.spawn(|| (&stream).write_all(&payload));
            let read = (&stream).take(len as u64).read_to_end(&mut echoed);
            (writing.join().unwrap(), read)
        });
        written.map_err(|e| format!("write: {e}"))?;
        read.map_err(|e| format!("read {} of {len}: {e}", echoed.len()))?;
        match echoed == payload {
            true => Ok(()),
            false => Err(format!("got {} bytes that differ", echoed.len())),
        }
    }

    // The environment variable marking the child process that plays the target and clients in the test below.
    const PEER: &str = "COMPLETION_RELAY_STRESS_PEER";
    // That test's connection count and the number of bytes passed per connection.
    const STRESS_CONNS: usize = 100;
    const STRESS_LEN: usize = 8 * 1024 * 1024;
    // How long one read or write of that test may wait. A connection waits for its first echoed byte while the
    // one relay thread serves the other 99, and that wait grows as the machine slows: at most 1.5~2.1 s with one
    // CPU and 4.7~5.8 s with half a CPU (Linux container, 6 and 4 runs). In a Windows CI run about eight times
    // slower than usual, the wait went over the 10 s of `TIMEOUT`. The limit only turns a hang into a failure,
    // so it is generous.
    const STRESS_TIMEOUT: Duration = Duration::from_secs(60);
    // The send and receive buffer size of the test peers' sockets.
    const SOCKET_BUFFER: usize = 64 * 1024;

    fn bound_buffers(stream: &std::net::TcpStream) {
        let socket = socket2::SockRef::from(stream);
        socket.set_send_buffer_size(SOCKET_BUFFER).unwrap();
        socket.set_recv_buffer_size(SOCKET_BUFFER).unwrap();
    }

    // When one thread handles many busy connections, the completions to deliver in a round exceed 256 (one
    // connection produces up to two receives and two sends, four completions, per round). Undelivered completions
    // are pushed to the next round, and the same socket is read again in the meantime, so several receive
    // completions pile up for one socket. Not one piled-up buffer may be lost, and the connection must not be
    // dropped because of receives we cancelled.
    //
    // A child process (`stress_peer`) plays the target (an echo server) and the clients. With everything in one
    // process, each connection uses four fds and exceeds macOS's default fd limit (256). Split this way, this
    // process (the proxy) and the child each use only two fds per connection.
    #[test]
    fn many_busy_connections_on_one_thread_keep_every_byte() {
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};

        let mut peer = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::stress_peer", "--ignored", "--nocapture"])
            .env(PEER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(peer.stdout.take().unwrap()).lines();
        // The value of a `<head> <value>` line the child reports. The child's `FAILURE` lines are kept for the
        // assertion message; other lines libtest prints are skipped. The head is looked for anywhere in a line:
        // when the child runs its tests one at a time (it sees one CPU, or inherits `RUST_TEST_THREADS=1`), libtest
        // prints `test tests::stress_peer ... ` before the test runs and without a line break, so the child's first
        // line follows it.
        let mut failures = Vec::new();
        let mut value = |head: &str| loop {
            let line = lines.next().expect("the peer ended early").unwrap();
            if let Some(at) = line.find(head) {
                return line[at + head.len()..].trim().to_string();
            }
            if let Some(at) = line.find("FAILURE") {
                failures.push(line[at..].to_string());
            }
        };
        let backend: SocketAddr = value("BACKEND").parse().unwrap();
        // The relay runs in this process; its trace lines go to stderr.
        let target = Target {
            addr: backend,
            tls: None,
        };
        let runtime = start_targets(vec![target], None, 1, true);
        let mut stdin = peer.stdin.take().unwrap();
        writeln!(stdin, "{}", runtime.local_addrs()[0]).unwrap();
        let result = value("RESULT");
        peer.wait().unwrap();
        assert_eq!(
            result,
            format!("0 of {STRESS_CONNS} failed"),
            "{}",
            failures.join("\n")
        );
        runtime.stop();
        runtime.join().unwrap();
    }

    // The child process of the test above. Starts the echo target and reports its address, establishes all
    // connections to the proxy address it receives, then passes bytes over all of them at once and reports the
    // result. It works only when the test binary picks just this test and starts it as a child.
    #[test]
    #[ignore = "the child process of many_busy_connections_on_one_thread_keep_every_byte"]
    fn stress_peer() {
        if std::env::var_os(PEER).is_none() {
            return;
        }
        println!("BACKEND {}", echo_backend());
        let mut line = String::new();
        io::stdin().read_line(&mut line).unwrap();
        let relay: SocketAddr = line.trim().parse().unwrap();
        // Starts sending together after all connections are established. They are established one at a time, so
        // macOS's listen queue (128) is not exceeded.
        let streams: Vec<_> = (0..STRESS_CONNS)
            .map(|_| {
                let stream = std::net::TcpStream::connect_timeout(&relay, TIMEOUT).unwrap();
                bound_buffers(&stream);
                stream
            })
            .collect();
        let clients: Vec<_> = streams
            .into_iter()
            .enumerate()
            .map(|(seed, stream)| {
                thread::spawn(move || round_trip(stream, seed, STRESS_LEN, STRESS_TIMEOUT))
            })
            .collect();
        let failures: Vec<String> = clients
            .into_iter()
            .filter_map(|client| client.join().unwrap().err())
            .collect();
        for failure in &failures {
            println!("FAILURE {failure}");
        }
        println!("RESULT {} of {STRESS_CONNS} failed", failures.len());
    }

    // When the target stops reading for a while, sending on the target side blocks. Meanwhile, buffers received
    // from the client are held and the direction's receive is cancelled. A cancelled receive is not an error, so
    // when the target starts reading, the receive is re-armed, every byte is passed on in order, and the
    // connection is not dropped.
    #[test]
    fn a_canceled_receive_resumes_and_keeps_every_byte() {
        const LEN: usize = 8 * 1024 * 1024;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let runtime = start(listener.local_addr().unwrap());
        let payload: Vec<u8> = (0..LEN).map(|i| (i % 253) as u8).collect();
        let expected = payload.clone();
        let backend = thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            bound_buffers(&conn);
            conn.set_read_timeout(Some(TIMEOUT)).unwrap();
            // While the target does not read, the proxy's send blocks.
            thread::sleep(Duration::from_millis(300));
            let mut got = vec![0; LEN];
            conn.read_exact(&mut got).unwrap();
            conn.write_all(b"done").unwrap();
            got == expected
        });

        let mut client =
            std::net::TcpStream::connect_timeout(&runtime.local_addrs()[0], TIMEOUT).unwrap();
        bound_buffers(&client);
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();
        client.write_all(&payload).unwrap();
        assert!(backend.join().unwrap(), "the backend got different bytes");
        // The connection is alive, so the target's answer reaches the client.
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"done");

        runtime.stop();
        runtime.join().unwrap();
    }

    // A `-pair` value needs a listen address and a target.
    #[test]
    fn a_pair_needs_a_listen_and_a_target() {
        let pair = |listen: &str, target: &str| Some((listen.to_string(), target.to_string()));
        assert_eq!(pair_arg("a:1=b:2"), pair("a:1", "b:2"));
        for refused in ["a:1=", "=b:2", "a:1"] {
            assert_eq!(pair_arg(refused), None, "{refused}");
        }
    }

    // A target that sends `tag` as the first byte and then sends back what it receives unchanged. One thread per
    // connection.
    fn tagged_backend(tag: u8) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { return };
                bound_buffers(&conn);
                thread::spawn(move || {
                    let (mut reader, mut writer) = (&conn, &conn);
                    let _ = writer.write_all(&[tag]);
                    let _ = io::copy(&mut reader, &mut writer);
                    let _ = conn.shutdown(std::net::Shutdown::Write);
                });
            }
        });
        addr
    }

    // Puts two `-pair`s on one thread, and connections to both targets move bytes at the same time. Each connection
    // reaches its own `-pair`'s target and not one byte is lost.
    // There is one connection per `-pair`. This process uses four fds per connection, and the test above, running
    // at the same time, uses close to macOS's default fd limit (256).
    #[test]
    fn two_pairs_reach_their_own_targets_and_keep_every_byte() {
        const LEN: usize = 8 * 1024 * 1024;
        let pairs = [tagged_backend(b'a'), tagged_backend(b'b')];
        let runtime = start_pairs(&pairs, 1);
        let clients: Vec<_> = runtime
            .local_addrs()
            .iter()
            .enumerate()
            .map(|(at, &addr)| {
                thread::spawn(move || {
                    let stream = std::net::TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
                    bound_buffers(&stream);
                    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                    let mut tag = [0];
                    (&stream).read_exact(&mut tag).unwrap();
                    assert_eq!(tag[0], b"ab"[at], "pair {at} reached another target");
                    round_trip(stream, at, LEN, TIMEOUT)
                })
            })
            .collect();
        for client in clients {
            client.join().unwrap().unwrap();
        }
        runtime.stop();
        runtime.join().unwrap();
    }
}
