//! Measurements, not checks: one runtime thread under four loads, and one runtime thread moving idle connections
//! (`bench_rearm`), each printing lines that start with `BENCH`. Nothing is asserted; a failed connection, or a
//! receive that ends with EOF or an error before the measurement ends, panics. Run them on a release build:
//! `cargo test --release -p corgio --test bench -- --ignored --nocapture`.
//!
//! The buffer size is `CORGIO_BENCH_BUFFER` bytes (the runtime's default if unset); the read size is the default,
//! which the runtime raises to the buffer size if the buffer is larger. Listening socket 0 takes connections
//! whose received bytes are counted and released (`pour`), and listening socket 1 takes connections whose
//! received bytes are sent back unchanged (`echo`, `relay`). A receive that finds no buffer waits for one; the
//! line reports how many times receives went into the wait queue in the window (`deferred`) and how many wait
//! at its end (`waiting`), from `buffer_stats`.
//!
//! An echo connection queues the buffers it receives and has one send at a time; after a partial send it sends
//! the rest. With `CORGIO_BENCH_SENDV=1` it sends the buffers waiting when the previous send ends with one
//! `send_vectored` (up to `MAX_SEND_BUFS`); otherwise it sends them one `send` at a time.
//!
//! The start and the end of the window are read on the runtime thread, in one message each: the time, the
//! thread's CPU time, the bytes received per pouring connection, the clients' count (round trips, or bytes read
//! back by the relay clients), and the thread's `deferred` and `waiting`. Rates are divided by the time measured
//! between the two.
//!
//! `part_min` and `part_max` are the smallest and the largest part of the bytes that one pouring connection
//! received in the window.
//!
//! `bench_rearm` has its own handler and no load: it measures, per idle connection on one thread, taking a
//! one-shot receive back and moving the socket to a new number (`Rearm`), one case after another.
#![cfg(unix)]

use corgio::{Buf, Builder, Completion, Context, Handler, Runtime, Sock, TimerId, MAX_SEND_BUFS};
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

// The time measured, after a warm-up.
const WINDOW: Duration = Duration::from_secs(3);
const WARM_UP: Duration = Duration::from_millis(300);
// The bytes a pouring connection writes at once.
const CHUNK: usize = 64 * 1024;
// The bytes of one echo request and of its response.
const MESSAGE: usize = 64;
// Echo tokens are the echo connection's number plus this value.
const ECHO: u64 = 1 << 20;
// Send tokens are the receive token plus this value.
const SEND: u64 = 1 << 40;
// The most threads that write the pouring connections of `bench_mixed`.
const WRITERS: usize = 4;

// The CPU time of the calling thread.
fn thread_cpu() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: a system call that writes only the local value it points to.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

// The runtime thread's state at one moment, read on that thread.
struct Snap {
    at: Instant,
    cpu: Duration,
    poured: Vec<u64>,
    ops: u64,
    deferred: u64,
    waiting: usize,
}

// A request for a [`Snap`]. If `last`, the measurement ends with it: receives that end afterwards are ignored.
struct Query {
    reply: mpsc::Sender<Snap>,
    last: bool,
}

// One echo connection: its socket, whether a send is pending, the buffers of the send (after it ends, what is left
// of them), and the received buffers waiting to be sent.
struct Echo {
    sock: Sock,
    pending: bool,
    sending: Vec<Buf>,
    waiting: VecDeque<Buf>,
}

struct Bench {
    // The bytes received per pouring connection, by its number.
    poured: Arc<Vec<AtomicU64>>,
    // What the clients count: the round trips the echo clients finished, or the bytes the relay clients read back.
    ops: Arc<AtomicU64>,
    // The number of pouring connections accepted so far.
    pouring: usize,
    echoes: Vec<Echo>,
    // Echo connections send with `send_vectored` (`CORGIO_BENCH_SENDV=1`).
    sendv: bool,
    // The measurement has ended.
    ended: bool,
}

impl Bench {
    // Starts the connection's next send if none is pending: what is left of the last send, topped up from the
    // waiting buffers (up to `MAX_SEND_BUFS` buffers with `sendv`, one otherwise).
    fn send_next(&mut self, cx: &mut Context<'_, Query>, at: usize) {
        let echo = &mut self.echoes[at];
        if echo.pending {
            return;
        }
        let most = if self.sendv { MAX_SEND_BUFS } else { 1 };
        while echo.sending.len() < most {
            let Some(buf) = echo.waiting.pop_front() else {
                break;
            };
            echo.sending.push(buf);
        }
        if echo.sending.is_empty() {
            return;
        }
        let token = ECHO + at as u64 + SEND;
        if self.sendv {
            cx.send_vectored(echo.sock, &echo.sending, token);
        } else {
            cx.send(echo.sock, &echo.sending[0], token);
        }
        echo.pending = true;
    }
}

impl Handler for Bench {
    type Message = Query;

    fn accepted(&mut self, cx: &mut Context<'_, Query>, listener: usize, sock: Sock) {
        if listener == 0 {
            cx.recv(sock, self.pouring as u64);
            self.pouring += 1;
        } else {
            cx.recv(sock, ECHO + self.echoes.len() as u64);
            self.echoes.push(Echo {
                sock,
                pending: false,
                sending: Vec::new(),
                waiting: VecDeque::new(),
            });
        }
    }

    fn completed(&mut self, cx: &mut Context<'_, Query>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(Ok(Some(buf)), _) if token < ECHO => {
                self.poured[token as usize].fetch_add(buf.len() as u64, Relaxed);
                cx.release(buf);
            }
            Completion::Recv(Ok(Some(buf)), _) => {
                let at = (token - ECHO) as usize;
                self.echoes[at].waiting.push_back(buf);
                self.send_next(cx, at);
            }
            Completion::Recv(result, _) => {
                assert!(
                    self.ended,
                    "receive {token} ended during the measurement: {result:?}"
                );
            }
            Completion::Sent(result) => {
                let at = (token - SEND - ECHO) as usize;
                let echo = &mut self.echoes[at];
                echo.pending = false;
                // Returns the buffers sent whole (all of them after an error) and keeps the rest of the others.
                let mut n = result.unwrap_or(usize::MAX);
                let mut whole = 0;
                for buf in echo.sending.iter_mut() {
                    if n < buf.len() {
                        buf.advance(n);
                        break;
                    }
                    n -= buf.len();
                    whole += 1;
                }
                for buf in echo.sending.drain(..whole) {
                    cx.release(buf);
                }
                self.send_next(cx, at);
            }
            Completion::Done(_) => {}
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Query>, query: Query) {
        let stats = cx.buffer_stats();
        let snap = Snap {
            at: Instant::now(),
            cpu: thread_cpu(),
            poured: self
                .poured
                .iter()
                .map(|count| count.load(Relaxed))
                .collect(),
            ops: self.ops.load(Relaxed),
            deferred: stats.deferred,
            waiting: stats.waiting,
        };
        self.ended |= query.last;
        let _ = query.reply.send(snap);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Query>, _timer: TimerId, _data: usize) {}
}

// The buffer size from `CORGIO_BENCH_BUFFER`. `None` if unset: the runtime's default.
fn buffer_size() -> Option<usize> {
    std::env::var("CORGIO_BENCH_BUFFER")
        .ok()
        .map(|value| value.parse().expect("CORGIO_BENCH_BUFFER is a byte count"))
}

// What the `BENCH` line prints for the buffer size.
fn buffer_name(buffer: Option<usize>) -> String {
    buffer.map_or_else(|| "default".to_string(), |bytes| bytes.to_string())
}

// Whether `CORGIO_BENCH_SENDV` is `1`.
fn sendv() -> bool {
    std::env::var("CORGIO_BENCH_SENDV").is_ok_and(|value| value == "1")
}

// Starts one runtime thread with `buffer`-byte buffers and room to count `pouring` pouring connections.
fn start(
    buffer: Option<usize>,
    pouring: usize,
    ops: &Arc<AtomicU64>,
) -> (Runtime<Query>, Arc<Vec<AtomicU64>>) {
    let poured: Arc<Vec<AtomicU64>> = Arc::new((0..pouring).map(|_| AtomicU64::new(0)).collect());
    let (counts, ops) = (Arc::clone(&poured), Arc::clone(ops));
    let any = "127.0.0.1:0".parse().unwrap();
    let mut builder = Builder::new().threads(1);
    if let Some(bytes) = buffer {
        builder = builder.buffer_size(bytes);
    }
    let runtime = builder
        .listen(any)
        .listen(any)
        .start(move |_cx| Bench {
            poured: Arc::clone(&counts),
            ops: Arc::clone(&ops),
            pouring: 0,
            echoes: Vec::new(),
            sendv: sendv(),
            ended: false,
        })
        .unwrap();
    (runtime, poured)
}

// The runtime thread's state now. If `last`, the measurement ends with it.
fn snap(runtime: &Runtime<Query>, last: bool) -> Snap {
    let (reply, answer) = mpsc::channel();
    assert!(runtime.handle().send(0, Query { reply, last }).is_ok());
    answer.recv_timeout(Duration::from_secs(10)).unwrap()
}

// Opens `count` connections to listening socket 0 and writes `CHUNK` bytes at a time to them until `stop`, from at
// most `threads` threads: each thread writes to its share of the connections in turn, blocking.
fn pour(
    runtime: &Runtime<Query>,
    count: usize,
    threads: usize,
    stop: &Arc<AtomicBool>,
) -> Vec<thread::JoinHandle<()>> {
    let addr = runtime.local_addrs()[0];
    let mut shares: Vec<Vec<TcpStream>> = (0..threads.min(count)).map(|_| Vec::new()).collect();
    for at in 0..count {
        let share = at % shares.len();
        shares[share].push(TcpStream::connect(addr).unwrap());
    }
    shares
        .into_iter()
        .map(|mut clients| {
            let stop = Arc::clone(stop);
            thread::spawn(move || {
                let chunk = vec![7u8; CHUNK];
                while !stop.load(Relaxed) {
                    for client in &mut clients {
                        if client.write_all(&chunk).is_err() {
                            return;
                        }
                    }
                }
            })
        })
        .collect()
}

// Opens `count` connections to listening socket 1 that send `MESSAGE` bytes and wait for the response until
// `stop`. Each counts its round trips in `ops` and, while `measuring`, records each round trip's time. Joining one
// returns those times.
fn echo(
    runtime: &Runtime<Query>,
    count: usize,
    stop: &Arc<AtomicBool>,
    measuring: &Arc<AtomicBool>,
    ops: &Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<Vec<Duration>>> {
    let addr = runtime.local_addrs()[1];
    (0..count)
        .map(|_| {
            let mut client = TcpStream::connect(addr).unwrap();
            client.set_nodelay(true).unwrap();
            client
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let (stop, measuring, ops) = (Arc::clone(stop), Arc::clone(measuring), Arc::clone(ops));
            thread::spawn(move || {
                let message = [7u8; MESSAGE];
                let mut back = [0u8; MESSAGE];
                let mut times = Vec::new();
                while !stop.load(Relaxed) {
                    let sent = Instant::now();
                    client.write_all(&message).unwrap();
                    client.read_exact(&mut back).unwrap();
                    if measuring.load(Relaxed) {
                        times.push(sent.elapsed());
                    }
                    ops.fetch_add(1, Relaxed);
                }
                times
            })
        })
        .collect()
}

// Opens `count` connections to listening socket 1. On each, one thread writes `CHUNK` bytes at a time until `stop`,
// blocking, and another reads back what comes and counts the bytes in `read_back`.
fn relay(
    runtime: &Runtime<Query>,
    count: usize,
    stop: &Arc<AtomicBool>,
    read_back: &Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<()>> {
    let addr = runtime.local_addrs()[1];
    let mut threads = Vec::new();
    for _ in 0..count {
        let mut writer = TcpStream::connect(addr).unwrap();
        let mut reader = writer.try_clone().unwrap();
        let stop = Arc::clone(stop);
        threads.push(thread::spawn(move || {
            let chunk = vec![7u8; CHUNK];
            while !stop.load(Relaxed) {
                if writer.write_all(&chunk).is_err() {
                    return;
                }
            }
        }));
        let read_back = Arc::clone(read_back);
        threads.push(thread::spawn(move || {
            let mut back = vec![0u8; CHUNK];
            while let Ok(n @ 1..) = reader.read(&mut back) {
                read_back.fetch_add(n as u64, Relaxed);
            }
        }));
    }
    threads
}

// What happened between two snapshots.
struct Window {
    secs: f64,
    cpu_s: f64,
    bytes: u64,
    ops: u64,
    // How many times receives went into the wait queue in the window, and how many wait at its end.
    deferred: u64,
    waiting: usize,
    // The smallest and the largest part of the bytes received in the window that one connection received.
    part_min: f64,
    part_max: f64,
}

impl Window {
    fn new(start: &Snap, end: &Snap) -> Window {
        let got: Vec<u64> = end
            .poured
            .iter()
            .zip(&start.poured)
            .map(|(a, b)| a - b)
            .collect();
        let bytes = got.iter().sum::<u64>();
        let sum = bytes.max(1) as f64;
        Window {
            secs: (end.at - start.at).as_secs_f64(),
            cpu_s: (end.cpu - start.cpu).as_secs_f64(),
            bytes,
            ops: end.ops - start.ops,
            deferred: end.deferred - start.deferred,
            waiting: end.waiting,
            part_min: got.iter().min().map_or(0.0, |&least| least as f64 / sum),
            part_max: got.iter().max().map_or(0.0, |&most| most as f64 / sum),
        }
    }

    fn mib_per_s(&self) -> f64 {
        self.bytes as f64 / self.secs / (1024.0 * 1024.0)
    }

    fn ops_per_s(&self) -> f64 {
        self.ops as f64 / self.secs
    }
}

/// 8 connections write 64 KiB at a time for 3 seconds.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_stream() {
    const CONNS: usize = 8;
    let buffer = buffer_size();
    let ops = Arc::new(AtomicU64::new(0));
    let (runtime, _poured) = start(buffer, CONNS, &ops);
    let stop = Arc::new(AtomicBool::new(false));
    let writers = pour(&runtime, CONNS, CONNS, &stop);
    thread::sleep(WARM_UP);
    let start = snap(&runtime, false);
    thread::sleep(WINDOW);
    let w = Window::new(&start, &snap(&runtime, true));
    stop.store(true, Relaxed);
    eprintln!(
        "BENCH stream buffer={} conns={CONNS} secs {:.3} MiB/s {:.0} cpu_s {:.3} deferred={} waiting={} \
         part_min {:.3} part_max {:.3}",
        buffer_name(buffer),
        w.secs,
        w.mib_per_s(),
        w.cpu_s,
        w.deferred,
        w.waiting,
        w.part_min,
        w.part_max,
    );
    runtime.stop();
    runtime.join().unwrap();
    for writer in writers {
        writer.join().unwrap();
    }
}

/// 8 connections to listening socket 1: on each, one thread writes 64 KiB at a time and another reads back
/// everything the runtime sends back, for 3 seconds. MiB/s counts the bytes read back.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_relay() {
    const CONNS: usize = 8;
    let buffer = buffer_size();
    let read_back = Arc::new(AtomicU64::new(0));
    let (runtime, _poured) = start(buffer, 0, &read_back);
    let stop = Arc::new(AtomicBool::new(false));
    let clients = relay(&runtime, CONNS, &stop, &read_back);
    thread::sleep(WARM_UP);
    let start = snap(&runtime, false);
    thread::sleep(WINDOW);
    let w = Window::new(&start, &snap(&runtime, true));
    stop.store(true, Relaxed);
    eprintln!(
        "BENCH relay buffer={} sendv={} conns={CONNS} secs {:.3} MiB/s {:.0} cpu_s {:.3} deferred={} waiting={}",
        buffer_name(buffer),
        u8::from(sendv()),
        w.secs,
        w.ops as f64 / w.secs / (1024.0 * 1024.0),
        w.cpu_s,
        w.deferred,
        w.waiting,
    );
    runtime.stop();
    runtime.join().unwrap();
    for client in clients {
        client.join().unwrap();
    }
}

/// 32 clients send 64-byte requests and wait for the 64-byte responses for 3 seconds.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_echo() {
    const CLIENTS: usize = 32;
    let buffer = buffer_size();
    let ops = Arc::new(AtomicU64::new(0));
    let (runtime, _poured) = start(buffer, 0, &ops);
    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let clients = echo(&runtime, CLIENTS, &stop, &measuring, &ops);
    thread::sleep(WARM_UP);
    let start = snap(&runtime, false);
    thread::sleep(WINDOW);
    let w = Window::new(&start, &snap(&runtime, true));
    stop.store(true, Relaxed);
    eprintln!(
        "BENCH echo buffer={} clients={CLIENTS} secs {:.3} ops/s {:.0} cpu_s {:.3} deferred={} waiting={}",
        buffer_name(buffer),
        w.secs,
        w.ops_per_s(),
        w.cpu_s,
        w.deferred,
        w.waiting,
    );
    for client in clients {
        client.join().unwrap();
    }
    runtime.stop();
    runtime.join().unwrap();
}

/// `CORGIO_BENCH_HEAVY` connections (32 if unset), written 64 KiB at a time by at most 4 threads, while 4 clients
/// send 64-byte requests and wait for the 64-byte responses, for 3 seconds.
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_mixed() {
    const SHORT: usize = 4;
    let heavy: usize = std::env::var("CORGIO_BENCH_HEAVY")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(32);
    let buffer = buffer_size();
    let ops = Arc::new(AtomicU64::new(0));
    let (runtime, _poured) = start(buffer, heavy, &ops);
    let stop = Arc::new(AtomicBool::new(false));
    let measuring = Arc::new(AtomicBool::new(false));
    let writers = pour(&runtime, heavy, WRITERS, &stop);
    let clients = echo(&runtime, SHORT, &stop, &measuring, &ops);
    thread::sleep(WARM_UP);
    measuring.store(true, Relaxed);
    let start = snap(&runtime, false);
    thread::sleep(WINDOW);
    let w = Window::new(&start, &snap(&runtime, true));
    measuring.store(false, Relaxed);
    stop.store(true, Relaxed);
    let mut times: Vec<Duration> = clients
        .into_iter()
        .flat_map(|client| client.join().unwrap())
        .collect();
    times.sort_unstable();
    let at = |q: f64| {
        times
            .get(((times.len() as f64 * q) as usize).min(times.len().saturating_sub(1)))
            .map_or(0.0, |time| time.as_secs_f64() * 1000.0)
    };
    eprintln!(
        "BENCH mixed buffer={} heavy={heavy} short={SHORT} secs {:.3} heavy_MiB/s {:.0} short_ops/s {:.0} \
         short_p50_ms {:.3} short_p99_ms {:.3} cpu_s {:.3} deferred={} waiting={} heavy_part_min {:.3} \
         heavy_part_max {:.3}",
        buffer_name(buffer),
        w.secs,
        w.mib_per_s(),
        w.ops_per_s(),
        at(0.50),
        at(0.99),
        w.cpu_s,
        w.deferred,
        w.waiting,
        w.part_min,
        w.part_max,
    );
    runtime.stop();
    runtime.join().unwrap();
    for writer in writers {
        writer.join().unwrap();
    }
}

// What one cycle of `bench_rearm` does on every idle connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Rearm {
    // `detach` and `attach_nonblocking`.
    Move,
    // `recv_once` and `disarm_recv`.
    Disarm,
    // `recv_once`, `disarm_recv`, `detach`, and `attach_nonblocking`.
    DisarmMove,
    // `recv_once` and `cancel_recv`; once the cancel's `Done` comes, `detach` and `attach_nonblocking`.
    CancelMove,
}

impl Rearm {
    fn name(self) -> &'static str {
        match self {
            Rearm::Move => "detach_attach",
            Rearm::Disarm => "recv_once_disarm",
            Rearm::DisarmMove => "recv_once_disarm_detach_attach",
            Rearm::CancelMove => "recv_once_cancel_done_detach_attach",
        }
    }
}

// The bit added to the token of a `cancel_recv` in `bench_rearm`. A receive's token is the connection's number.
const CANCEL: u64 = 1 << 30;

// The runtime thread's state in `bench_rearm`: the time, its CPU time, the cycles finished, and the time spent in
// the calls the cycle measures.
struct RearmSnap {
    at: Instant,
    cpu: Duration,
    cycles: u64,
    calls: Duration,
}

enum RearmQuery {
    // The number of connections accepted so far.
    Count(mpsc::Sender<usize>),
    // Starts the cycles.
    Start,
    Snap(mpsc::Sender<RearmSnap>),
}

// The handler of `bench_rearm`. Its peers send nothing. A cycle runs once per round (`request_turn`, then
// `after_completions`); with `CancelMove` the next cycle starts when the last `Done` of the previous one comes.
struct Rearmer {
    case: Rearm,
    socks: Vec<Sock>,
    running: bool,
    // `CancelMove`: the cancels of this cycle whose `Done` has not come.
    left: usize,
    cycles: u64,
    calls: Duration,
}

impl Rearmer {
    // Moves connection `at` to a new number on this thread.
    fn move_one(&mut self, cx: &mut Context<'_, RearmQuery>, at: usize) {
        let stream = cx.detach(self.socks[at]).unwrap();
        self.socks[at] = cx.attach_nonblocking(stream).unwrap();
    }

    fn cycle(&mut self, cx: &mut Context<'_, RearmQuery>) {
        let began = Instant::now();
        for at in 0..self.socks.len() {
            let sock = self.socks[at];
            match self.case {
                Rearm::Move => self.move_one(cx, at),
                Rearm::Disarm => {
                    cx.recv_once(sock, at as u64);
                    cx.disarm_recv(sock).unwrap();
                }
                Rearm::DisarmMove => {
                    cx.recv_once(sock, at as u64);
                    cx.disarm_recv(sock).unwrap();
                    self.move_one(cx, at);
                }
                Rearm::CancelMove => {
                    cx.recv_once(sock, at as u64);
                    cx.cancel_recv(sock, at as u64 | CANCEL);
                }
            }
        }
        self.calls += began.elapsed();
        if self.case == Rearm::CancelMove {
            self.left = self.socks.len();
        } else {
            self.cycles += 1;
            cx.request_turn();
        }
    }
}

impl Handler for Rearmer {
    type Message = RearmQuery;

    fn accepted(&mut self, _cx: &mut Context<'_, RearmQuery>, _listener: usize, sock: Sock) {
        self.socks.push(sock);
    }

    fn completed(&mut self, cx: &mut Context<'_, RearmQuery>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(Err(error), false)
                if error.raw_os_error() == Some(libc::ECANCELED) => {}
            Completion::Done(Ok(())) if token & CANCEL != 0 => {
                let began = Instant::now();
                self.move_one(cx, (token & !CANCEL) as usize);
                self.calls += began.elapsed();
                self.left -= 1;
                if self.left == 0 {
                    self.cycles += 1;
                    self.cycle(cx);
                }
            }
            other => panic!("unexpected completion {token}: {other:?}"),
        }
    }

    fn after_completions(&mut self, cx: &mut Context<'_, RearmQuery>) {
        if self.running && self.case != Rearm::CancelMove {
            self.cycle(cx);
        }
    }

    fn message(&mut self, cx: &mut Context<'_, RearmQuery>, query: RearmQuery) {
        match query {
            RearmQuery::Count(reply) => {
                let _ = reply.send(self.socks.len());
            }
            RearmQuery::Start => {
                self.running = true;
                self.cycle(cx);
            }
            RearmQuery::Snap(reply) => {
                let _ = reply.send(RearmSnap {
                    at: Instant::now(),
                    cpu: thread_cpu(),
                    cycles: self.cycles,
                    calls: self.calls,
                });
            }
        }
    }
}

/// 1000 idle connections on one thread; each cycle takes every connection through one `Rearm` case, for
/// 3 seconds per case. `ns/conn` is the wall time per connection and cycle, `cpu_ns/conn` the runtime thread's
/// CPU time, and `calls_ns/conn` the time spent in the calls the case makes (with `CancelMove`, also the moves
/// made in the `Done` callbacks).
#[test]
#[ignore = "a measurement; run it on a release build with --ignored"]
fn bench_rearm() {
    const CONNS: usize = 1000;
    for case in [
        Rearm::Move,
        Rearm::Disarm,
        Rearm::DisarmMove,
        Rearm::CancelMove,
    ] {
        let runtime = Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |_cx| Rearmer {
                case,
                socks: Vec::new(),
                running: false,
                left: 0,
                cycles: 0,
                calls: Duration::ZERO,
            })
            .unwrap();
        let addr = runtime.local_addrs()[0];
        let clients: Vec<TcpStream> = (0..CONNS)
            .map(|_| TcpStream::connect(addr).unwrap())
            .collect();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let (reply, answer) = mpsc::channel();
            assert!(runtime.handle().send(0, RearmQuery::Count(reply)).is_ok());
            if answer.recv_timeout(Duration::from_secs(10)).unwrap() == CONNS {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the connections were not accepted"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let snap = || {
            let (reply, answer) = mpsc::channel();
            assert!(runtime.handle().send(0, RearmQuery::Snap(reply)).is_ok());
            answer.recv_timeout(Duration::from_secs(10)).unwrap()
        };
        assert!(runtime.handle().send(0, RearmQuery::Start).is_ok());
        thread::sleep(WARM_UP);
        let start = snap();
        thread::sleep(WINDOW);
        let end = snap();
        let done = ((end.cycles - start.cycles) * CONNS as u64) as f64;
        let per = |time: Duration| time.as_secs_f64() * 1e9 / done;
        eprintln!(
            "BENCH rearm case={} conns={CONNS} cycles={} ns/conn {:.0} cpu_ns/conn {:.0} calls_ns/conn {:.0}",
            case.name(),
            end.cycles - start.cycles,
            per(end.at - start.at),
            per(end.cpu - start.cpu),
            per(end.calls - start.calls),
        );
        runtime.stop();
        runtime.join().unwrap();
        drop(clients);
    }
}
