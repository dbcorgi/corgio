//! Fairness under load: connections take turns, receives are not cut off when many connections pour, and timers,
//! messages, stop, and accepts are not held up while connections keep the thread receiving.
//!
//! Everything runs end to end over loopback connections and is checked within generous bounds.
//!
//! These tests keep connections full and so use much of the system's socket buffer memory. They are a separate
//! binary so that they do not run at the same time as other tests.

#[path = "../runtime/common/mod.rs"]
mod common;

use crate::common::{is_no_buffers, TIMEOUT};
use corgio::{Builder, Completion, Context, Handler, Runtime, Sock, TimerId};
use std::io::{self, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// The bytes the peer writes at once.
const CHUNK: usize = 64 * 1024;
// The receive buffer of the runtime's end of a connection filled before receiving starts.
const RECV_BUFFER: usize = 1024 * 1024;
// The bytes `fill` aims to have waiting in each such receive buffer.
const BACKLOG: u64 = 512 * 1024;

struct Job(Box<Work>);

type Work = dyn for<'a> FnOnce(&mut Split, &mut Context<'a, Job>) + Send;

// One accepted connection. Its number (its position in `Conns`) is the connection's receive token.
struct Conn {
    listener: usize,
    // The bytes received on it.
    received: u64,
}

#[derive(Debug)]
enum Seen {
    // (listening socket number, connection number, socket)
    Accepted(usize, u64, Sock),
    // The receive ended (`more` is false). `Ok(None)` on EOF, `Ok(Some(byte count))` if it ended with a buffer.
    Ended(u64, io::Result<Option<usize>>),
    // The timer fired at this time.
    Fired(Instant),
}

// A handler for two listening sockets (number 0 and 1). On connections of a listening socket with `arm` on, it
// arms a continuous receive right away. It returns received buffers right away and counts the bytes received per
// listening socket, and separately in `counted`.
struct Split {
    arm: [bool; 2],
    conns: Vec<Conn>,
    bytes: Arc<[AtomicU64; 2]>,
    counted: Arc<Counted>,
    seen: Sender<Seen>,
}

// The bytes received per listening socket until some connection has received `limit` bytes. While every
// connection had at least `limit` bytes waiting, none ran out of data in that time.
struct Counted {
    limit: AtomicU64,
    bytes: [AtomicU64; 2],
    // Some connection has received `limit` bytes.
    ended: AtomicBool,
}

impl Handler for Split {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, listener: usize, sock: Sock) {
        let token = self.conns.len() as u64;
        self.conns.push(Conn {
            listener,
            received: 0,
        });
        if self.arm[listener] {
            cx.recv_vectored(sock, token);
        }
        self.seen
            .send(Seen::Accepted(listener, token, sock))
            .unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(result, more) => {
                let conn = &mut self.conns[token as usize];
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let len = buf.len();
                        cx.release(buf);
                        self.bytes[conn.listener].fetch_add(len as u64, Relaxed);
                        conn.received += len as u64;
                        let counted = &self.counted;
                        if !counted.ended.load(Relaxed) {
                            counted.bytes[conn.listener].fetch_add(len as u64, Relaxed);
                            if conn.received >= counted.limit.load(Relaxed) {
                                counted.ended.store(true, Relaxed);
                            }
                        }
                        len
                    })
                });
                if !more {
                    self.seen.send(Seen::Ended(token, result)).unwrap();
                }
            }
            Completion::Sent(_) => unreachable!("nothing is sent"),
            Completion::Done(_) => unreachable!("nothing is closed or cancelled"),
            other => panic!("unexpected completion: {other:?}"),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
        self.seen.send(Seen::Fired(Instant::now())).unwrap();
    }
}

// Each test in this file keeps a thread busy with loopback connections and measures the ratio of received
// bytes. Run together, they run short of CPU and the peers' write rate wobbles, so they run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

struct Fixture {
    runtime: Runtime<Job>,
    bytes: Arc<[AtomicU64; 2]>,
    counted: Arc<Counted>,
    seen: Receiver<Seen>,
    // The flag that stops the peers that write without pause.
    stop: Arc<AtomicBool>,
    writers: Vec<JoinHandle<()>>,
    // Peers that send nothing. They are not closed until the test ends.
    silent: Vec<TcpStream>,
    // Peers whose socket buffers the test fills (`fill`), non-blocking. They are not closed until the test ends.
    filled: Vec<TcpStream>,
    // Released after the runtime is dropped first (fields are dropped in declaration order).
    _serial: MutexGuard<'static, ()>,
}

// Starts with one thread and two listening sockets.
fn start(arm: [bool; 2]) -> Fixture {
    // Even if an earlier test fails while holding the lock, later tests still run.
    let serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let bytes = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    let counted = Arc::new(Counted {
        limit: AtomicU64::new(u64::MAX),
        bytes: [AtomicU64::new(0), AtomicU64::new(0)],
        ended: AtomicBool::new(false),
    });
    let (seen, seen_rx) = mpsc::channel();
    let (handler_bytes, handler_counted) = (Arc::clone(&bytes), Arc::clone(&counted));
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |_cx| Split {
            arm,
            conns: Vec::new(),
            bytes: Arc::clone(&handler_bytes),
            counted: Arc::clone(&handler_counted),
            seen: seen.clone(),
        })
        .unwrap();
    Fixture {
        runtime,
        bytes,
        counted,
        seen: seen_rx,
        stop: Arc::new(AtomicBool::new(false)),
        writers: Vec::new(),
        silent: Vec::new(),
        filled: Vec::new(),
        _serial: serial,
    }
}

impl Fixture {
    fn next(&self) -> Seen {
        self.seen.recv_timeout(TIMEOUT).unwrap()
    }

    // Connects to listening socket number `listener` and fetches the number and socket of the connection the runtime
    // accepted.
    fn accept(&self, listener: usize) -> (TcpStream, u64, Sock) {
        // Connections opened while others pour can find macOS short of socket buffer memory, as the writes in
        // `pour` can: such a connect is tried again.
        let addr = self.runtime.local_addrs()[listener];
        let deadline = Instant::now() + TIMEOUT;
        let client = loop {
            match TcpStream::connect_timeout(&addr, TIMEOUT) {
                Ok(client) => break client,
                Err(error) if is_no_buffers(&error) && Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(1))
                }
                Err(error) => panic!("connect: {error}"),
            }
        };
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        client.set_write_timeout(Some(TIMEOUT)).unwrap();
        match self.next() {
            Seen::Accepted(at, token, sock) if at == listener => (client, token, sock),
            other => panic!("expected an accepted connection, got {other:?}"),
        }
    }

    // Opens `count` connections that write without pause to listening socket number `listener`. A peer stops
    // writing only at an error that ends its connection: a send that fails for lack of the system's socket buffer
    // memory (`is_no_buffers`) is tried again, so the connection stays open. Part of such a send may have gone
    // out already, which does not matter here: the bytes are only counted.
    fn pour(&mut self, listener: usize, count: usize) {
        for _ in 0..count {
            let (mut client, _, _) = self.accept(listener);
            let stop = Arc::clone(&self.stop);
            self.writers.push(thread::spawn(move || {
                let chunk = vec![7; CHUNK];
                while !stop.load(Relaxed) {
                    match client.write(&chunk) {
                        Ok(_) => {}
                        Err(error) if is_no_buffers(&error) => {
                            thread::sleep(Duration::from_millis(1))
                        }
                        Err(_) => return,
                    }
                }
            }));
        }
    }

    fn received(&self) -> [u64; 2] {
        [self.bytes[0].load(Relaxed), self.bytes[1].load(Relaxed)]
    }

    // Opens `count` connections to listening socket number `listener` without a receive armed: on the runtime's
    // end the receive buffer is `RECV_BUFFER` bytes, and on the peer's end the send buffer is small, so what the
    // peer writes mostly waits in the runtime's end. Returns their numbers and sockets.
    fn open_unarmed(&mut self, listener: usize, count: usize) -> Vec<(u64, Sock)> {
        (0..count)
            .map(|_| {
                let (client, token, sock) = self.accept(listener);
                socket2::SockRef::from(&client)
                    .set_send_buffer_size(CHUNK)
                    .unwrap();
                client.set_nonblocking(true).unwrap();
                self.filled.push(client);
                // The runtime's end is detached for a moment to set its receive buffer.
                let sock = self.call(move |_split, cx| {
                    let stream = cx.detach(sock).unwrap();
                    socket2::SockRef::from(&stream)
                        .set_recv_buffer_size(RECV_BUFFER)
                        .unwrap();
                    cx.attach(stream).unwrap()
                });
                (token, sock)
            })
            .collect()
    }

    // Writes on the peers of `open_unarmed` and returns how many bytes at least wait in the receive buffer of
    // every runtime's end. A byte the peer has written and that is no longer in its send buffer has been
    // acknowledged, and so waits in the receiving end (nothing reads yet): at least the bytes written minus the
    // send buffer size. Writes until that reaches `BACKLOG`, or, if the receive buffers hold less, until nothing
    // more fits for a while and at least two full reads (`CHUNK` each) wait.
    fn fill(&mut self) -> u64 {
        let chunk = vec![7; CHUNK];
        let mut written = vec![0u64; self.filled.len()];
        let mut wrote_at = Instant::now();
        let deadline = Instant::now() + TIMEOUT;
        loop {
            for (client, written) in self.filled.iter_mut().zip(&mut written) {
                loop {
                    match client.write(&chunk) {
                        Ok(n) => {
                            *written += n as u64;
                            wrote_at = Instant::now();
                        }
                        // Nothing fits now: the send buffer is full, or socket buffer memory is short.
                        Err(error)
                            if error.kind() == io::ErrorKind::WouldBlock
                                || is_no_buffers(&error) =>
                        {
                            break
                        }
                        Err(error) => panic!("filling failed: {error}"),
                    }
                }
            }
            let waiting = self
                .filled
                .iter()
                .zip(&written)
                .map(|(client, &written)| {
                    let send_buffer = socket2::SockRef::from(client).send_buffer_size().unwrap();
                    written.saturating_sub(send_buffer as u64)
                })
                .min()
                .unwrap();
            let full = wrote_at.elapsed() >= Duration::from_millis(100);
            if waiting >= BACKLOG || (full && waiting >= 2 * CHUNK as u64) {
                return waiting;
            }
            assert!(Instant::now() < deadline, "the socket buffers never filled");
            thread::sleep(Duration::from_millis(5));
        }
    }

    // The bytes received per listening socket during one window after receiving has started.
    fn received_during(&self, window: Duration, both: bool) -> [u64; 2] {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let got = self.received();
            if got[0] > 0 && (!both || got[1] > 0) {
                break;
            }
            assert!(Instant::now() < deadline, "nothing was received");
            thread::sleep(Duration::from_millis(5));
        }
        // Measures without the first few rounds (before every connection has started receiving).
        thread::sleep(Duration::from_millis(100));
        let before = self.received();
        thread::sleep(window);
        let after = self.received();
        [after[0] - before[0], after[1] - before[1]]
    }

    // The bytes each connection has received so far, with its number (its position in `conns`) and its
    // listening socket's number.
    fn conn_received(&self) -> Vec<(u64, usize, u64)> {
        self.call(|split, _cx| {
            split
                .conns
                .iter()
                .enumerate()
                .map(|(token, conn)| (token as u64, conn.listener, conn.received))
                .collect()
        })
    }

    // The bytes each connection received during one window after receiving has started, with its number, per
    // listening socket.
    fn received_per_conn_during(&self, window: Duration) -> [Vec<(u64, u64)>; 2] {
        // Measures without the first few rounds (before every connection has started receiving).
        thread::sleep(Duration::from_millis(100));
        let before = self.conn_received();
        thread::sleep(window);
        let after = self.conn_received();
        let mut deltas: [Vec<(u64, u64)>; 2] = [Vec::new(), Vec::new()];
        for ((token, listener, start), (_, _, end)) in before.iter().zip(&after) {
            deltas[*listener].push((*token, end - start));
        }
        deltas
    }

    fn call<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Split, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |split, cx| reply.send(f(split, cx)).unwrap()));
        assert!(self.runtime.handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    fn stop(self) {
        self.stop.store(true, Relaxed);
        self.runtime.stop();
        self.runtime.join().unwrap();
        for writer in self.writers {
            writer.join().unwrap();
        }
    }
}

fn ratio([a, b]: [u64; 2]) -> f64 {
    assert!(a > 0, "listening socket 0 received nothing");
    b as f64 / a as f64
}

// The defect this test catches: connections are not read in turn, one read each per round.
//
// A has three times as many connections as B. Data is put waiting on every connection first, then all receives are
// armed at once, and the bytes are counted only until some connection has received what was known to wait on each
// connection, so no connection runs out of data while counting. How fast the peers and the kernel deliver data
// does not enter into it.
#[test]
fn connections_receive_alike() {
    let mut fixture = start([false; 2]);
    let mut conns = fixture.open_unarmed(0, 48);
    conns.extend(fixture.open_unarmed(1, 16));
    let waiting = fixture.fill();
    fixture.counted.limit.store(waiting, Relaxed);
    fixture.call(move |_split, cx| {
        for (token, sock) in conns {
            cx.recv_vectored(sock, token);
        }
    });
    let deadline = Instant::now() + TIMEOUT;
    while !fixture.counted.ended.load(Relaxed) {
        assert!(
            Instant::now() < deadline,
            "no connection received {waiting} bytes"
        );
        thread::sleep(Duration::from_millis(5));
    }
    let got = [
        fixture.counted.bytes[0].load(Relaxed),
        fixture.counted.bytes[1].load(Relaxed),
    ];
    fixture.stop();
    let alike = ratio(got);

    // Each connection gets one read per round, so it is close to the ratio of connection counts (16 / 48).
    assert!((0.2..0.5).contains(&alike), "B/A = {alike:.2}");
}

// The defect this test catches: reading more in a round than the runtime delivers in a round.
//
// 80 connections pour, and the handler returns every buffer right away. If the completions the
// runtime has read but not yet delivered pile up, they hold the whole pool, although the handler holds nothing,
// and receives wait for buffers. No receive may end or wait.
#[test]
fn many_pouring_connections_keep_their_receives() {
    let mut fixture = start([true; 2]);
    fixture.pour(0, 64);
    fixture.pour(1, 16);
    fixture.received_during(Duration::from_secs(3), true);
    let ended: Vec<String> = fixture
        .seen
        .try_iter()
        .filter_map(|seen| match seen {
            Seen::Ended(token, result) => Some(format!("{token}: {result:?}")),
            _ => None,
        })
        .collect();
    let (reply, deferred) = mpsc::channel();
    let ask = Job(Box::new(move |_split, cx| {
        reply.send(cx.buffer_stats().deferred).unwrap()
    }));
    assert!(fixture.runtime.handle().send(0, ask).is_ok());
    let deferred = deferred.recv_timeout(TIMEOUT).unwrap();
    fixture.stop();
    assert!(ended.is_empty(), "receives ended: {ended:?}");
    assert_eq!(deferred, 0, "receives waited for buffers");
}

// Checks that the connections of both listening sockets kept receiving. A connection receives only while its
// peer has data waiting, and a loaded machine can leave a peer's thread unscheduled for much of the window, so
// the bytes per connection vary. The runtime reads every connection with data once per round, so more than half
// of the connections of each listening socket must have been read. The connections in `skip` never receive and
// do not count. `connections_receive_alike` compares the bytes per round with data waiting on every connection.
fn assert_both_sockets_receive(fixture: &Fixture, skip: &[u64]) {
    let mut got = fixture.received_per_conn_during(Duration::from_millis(600));
    for (listener, conns) in got.iter_mut().enumerate() {
        let mut bytes: Vec<u64> = conns
            .iter()
            .filter(|(token, _)| !skip.contains(token))
            .map(|&(_, bytes)| bytes)
            .collect();
        let connections = bytes.len();
        let received = bytes.iter().filter(|&&bytes| bytes > 0).count();
        bytes.sort_unstable();
        assert!(
            bytes[(connections - 1) / 2] > 0,
            "listening socket {listener}: {received} of {connections} connections received"
        );
    }
}

// The median. It is not swayed by occasional long delays (when the thread loses the CPU).
fn median(mut delays: Vec<Duration>) -> Duration {
    delays.sort();
    delays[delays.len() / 2]
}

// Gives both listening sockets connections that write without pause, so the thread keeps receiving without
// pause.
fn saturated() -> Fixture {
    let mut fixture = start([true; 2]);
    fixture.pour(0, 24);
    fixture.pour(1, 16);
    fixture.received_during(Duration::from_millis(50), true);
    fixture
}

// The defect this test catches: timers and messages get pushed behind receives while connections are saturated.
#[test]
fn timer_and_message_are_not_held_up_by_saturated_connections() {
    const LATE: Duration = Duration::from_millis(60);
    let fixture = saturated();

    let mut message_delays = Vec::new();
    let mut timer_delays = Vec::new();
    for _ in 0..9 {
        let sent = Instant::now();
        let handled = fixture.call(|_split, _cx| Instant::now());
        message_delays.push(handled - sent);

        let deadline = fixture.call(|_split, cx| {
            let deadline = Instant::now() + Duration::from_millis(10);
            cx.set_timer(deadline, 0);
            deadline
        });
        let fired = match fixture.next() {
            Seen::Fired(at) => at,
            other => panic!("expected the timer, got {other:?}"),
        };
        assert!(fired >= deadline, "fired {:?} early", deadline - fired);
        timer_delays.push(fired - deadline);
    }
    let (message, timer) = (median(message_delays), median(timer_delays));
    assert!(message < LATE, "messages took {message:?}");
    assert!(timer < LATE, "timers fired {timer:?} late");

    // Meanwhile both listening sockets' connections kept receiving.
    assert_both_sockets_receive(&fixture, &[]);
    fixture.stop();
}

// The defect this test catches: the run state is seen late while connections are saturated.
#[test]
fn stop_is_not_held_up_by_saturated_connections() {
    const LATE: Duration = Duration::from_millis(150);
    for _ in 0..3 {
        // Holds the receiving side and the lock until this iteration ends.
        let Fixture {
            runtime,
            stop,
            writers,
            bytes: _bytes,
            counted: _counted,
            seen: _seen,
            silent: _silent,
            filled: _filled,
            _serial,
        } = saturated();
        let asked = Instant::now();
        runtime.stop();
        runtime.join().unwrap();
        let took = asked.elapsed();
        stop.store(true, Relaxed);
        for writer in writers {
            writer.join().unwrap();
        }
        assert!(took < LATE, "stopping took {took:?}");
    }
}

// The defect this test catches: new connections are accepted late while connections are saturated.
#[test]
fn new_connections_are_accepted_while_connections_are_saturated() {
    const LATE: Duration = Duration::from_millis(60);
    let mut fixture = saturated();

    let mut delays = Vec::new();
    let mut silent = Vec::new();
    for _ in 0..9 {
        let asked = Instant::now();
        // This connection sends nothing, so it does no work after being accepted.
        let (client, token, _) = fixture.accept(0);
        delays.push(asked.elapsed());
        silent.push(token);
        fixture.silent.push(client);
    }
    let delay = median(delays);
    assert!(delay < LATE, "accepting took {delay:?}");

    // Meanwhile both listening sockets' connections kept receiving.
    assert_both_sockets_receive(&fixture, &silent);
    fixture.stop();
}

// A handler that receives on every connection with a continuing receive and returns each buffer at once, noting
// the most buffers the completions waiting for delivery held and the bytes received.
struct Bulk {
    socks: Vec<Sock>,
    max_held: Arc<AtomicUsize>,
    bytes: Arc<AtomicU64>,
}

impl Handler for Bulk {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        cx.recv_vectored(sock, self.socks.len() as u64);
        self.socks.push(sock);
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        if let Completion::Recv(Ok(Some(buf)), more) = completion {
            self.max_held.fetch_max(cx.buffer_stats().held, Relaxed);
            self.bytes.fetch_add(buf.len() as u64, Relaxed);
            cx.release(buf);
            if !more {
                cx.recv_vectored(self.socks[token as usize], token);
            }
        }
    }
}

// The test below needs about two descriptors per connection, and some systems start a process with a soft limit
// of 256 open files (macOS). The soft limit is raised toward the hard one and not lowered again: other tests run
// in this process at the same time, and a lower limit could fail their opens.
#[cfg(unix)]
fn raise_open_files(want: u64) {
    let want = want as libc::rlim_t;
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a valid rlimit that lives through the calls.
    unsafe {
        assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0);
        if limit.rlim_cur < want {
            limit.rlim_cur = want.min(limit.rlim_max);
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limit), 0);
        }
    }
}

#[cfg(not(unix))]
fn raise_open_files(_want: u64) {}

/// Catches a round after a cut one that read until the queue held its length at the start plus a round's worth,
/// while it delivered between the reads (a read that fills its buffers is delivered at once): with enough sockets
/// in bulk each such round read twice what it delivered and handed its allowance on, so the completions waiting
/// grew by a round's worth every round until they held the whole buffer pool. They must stay near a round's
/// worth (256 completions here are 256 buffers); before the fix they reached 8188 of 8192.
#[test]
fn many_sockets_in_bulk_keep_the_completions_waiting_near_a_rounds_worth() {
    // Even if an earlier test fails while holding the lock, this one still runs.
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // More than 512 / 4: at the default sizes a full read fills four buffers, and a round after a cut one read up
    // to 512 completions.
    const SOCKETS: usize = 200;
    const WRITERS: usize = 8;
    raise_open_files(4 * SOCKETS as u64 + 256);
    let max_held = Arc::new(AtomicUsize::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let (held, received) = (Arc::clone(&max_held), Arc::clone(&bytes));
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Bulk {
            socks: Vec::new(),
            max_held: Arc::clone(&held),
            bytes: Arc::clone(&received),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    let clients: Vec<TcpStream> = (0..SOCKETS)
        .map(|_| TcpStream::connect(addr).unwrap())
        .collect();

    // Every writer keeps its share of the connections full until told to stop.
    let stop = Arc::new(AtomicBool::new(false));
    let mut shares: Vec<Vec<TcpStream>> = (0..WRITERS).map(|_| Vec::new()).collect();
    for (at, client) in clients.into_iter().enumerate() {
        shares[at % WRITERS].push(client);
    }
    let writers: Vec<_> = shares
        .into_iter()
        .map(|mut share| {
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let chunk = vec![7u8; 64 * 1024];
                while !stop.load(Relaxed) {
                    for client in &mut share {
                        // macOS can run short of loopback buffer memory under this load, as `pour` notes; the
                        // bytes are only counted, so a write that fails so is not tried again.
                        match client.write_all(&chunk) {
                            Ok(()) => {}
                            Err(error) if is_no_buffers(&error) => {
                                thread::sleep(Duration::from_millis(1))
                            }
                            Err(error) => panic!("write: {error}"),
                        }
                    }
                }
                share
            })
        })
        .collect();
    thread::sleep(Duration::from_secs(1));
    stop.store(true, Relaxed);
    let shares: Vec<Vec<TcpStream>> = writers.into_iter().map(|w| w.join().unwrap()).collect();

    // The load happened: a lot went through, which takes full reads on many sockets.
    let total = bytes.load(Relaxed);
    assert!(total > 64 << 20, "only {total} bytes were received");
    let most = max_held.load(Relaxed);
    assert!(
        most < 1024,
        "completions waiting for delivery held {most} buffers"
    );

    drop(shares);
    runtime.stop();
    runtime.join().unwrap();
}
