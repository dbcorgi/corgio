//! Fairness under load: connections take turns, receives are not cut off when many connections pour, and timers,
//! messages, stop, and accepts are not held up while connections keep the thread receiving.
//!
//! Everything runs end to end over loopback connections and is checked within generous bounds.

use crate::common::{connect, TIMEOUT};
use corgio::{Builder, Completion, Context, Handler, Runtime, Sock, TimerId};
use std::io::{self, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// The window over which byte ratios are measured.
const WINDOW: Duration = Duration::from_millis(600);
// The bytes the peer writes at once.
const CHUNK: usize = 64 * 1024;

struct Job(Box<Work>);

type Work = dyn for<'a> FnOnce(&mut Split, &mut Context<'a, Job>) + Send;

// One accepted connection. Its number (its position in `Conns`) is the connection's receive token.
struct Conn {
    listener: usize,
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
// listening socket.
struct Split {
    arm: [bool; 2],
    conns: Vec<Conn>,
    bytes: Arc<[AtomicU64; 2]>,
    seen: Sender<Seen>,
}

impl Handler for Split {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, listener: usize, sock: Sock) {
        let token = self.conns.len() as u64;
        self.conns.push(Conn { listener });
        if self.arm[listener] {
            cx.recv(sock, token);
        }
        self.seen
            .send(Seen::Accepted(listener, token, sock))
            .unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        match completion {
            Completion::Recv(result, more) => {
                let conn = &self.conns[token as usize];
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let len = buf.len();
                        cx.release(buf);
                        self.bytes[conn.listener].fetch_add(len as u64, Relaxed);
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
    seen: Receiver<Seen>,
    // The flag that stops the peers that write without pause.
    stop: Arc<AtomicBool>,
    writers: Vec<JoinHandle<()>>,
    // Peers that send nothing. They are not closed until the test ends.
    silent: Vec<TcpStream>,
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
    let (seen, seen_rx) = mpsc::channel();
    let counted = Arc::clone(&bytes);
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |_cx| Split {
            arm,
            conns: Vec::new(),
            bytes: Arc::clone(&counted),
            seen: seen.clone(),
        })
        .unwrap();
    Fixture {
        runtime,
        bytes,
        seen: seen_rx,
        stop: Arc::new(AtomicBool::new(false)),
        writers: Vec::new(),
        silent: Vec::new(),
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
        let client = connect(self.runtime.local_addrs()[listener]);
        match self.next() {
            Seen::Accepted(at, token, sock) if at == listener => (client, token, sock),
            other => panic!("expected an accepted connection, got {other:?}"),
        }
    }

    // Opens `count` connections that write without pause to listening socket number `listener`.
    fn pour(&mut self, listener: usize, count: usize) {
        for _ in 0..count {
            let (mut client, _, _) = self.accept(listener);
            let stop = Arc::clone(&self.stop);
            self.writers.push(thread::spawn(move || {
                let chunk = vec![7; CHUNK];
                while !stop.load(Relaxed) {
                    if client.write_all(&chunk).is_err() {
                        return;
                    }
                }
            }));
        }
    }

    fn received(&self) -> [u64; 2] {
        [self.bytes[0].load(Relaxed), self.bytes[1].load(Relaxed)]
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
// A has three times as many connections as B.
#[test]
fn connections_receive_alike() {
    let mut fixture = start([true; 2]);
    fixture.pour(0, 48);
    fixture.pour(1, 16);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let alike = ratio(got);

    // Each connection gets one read, so it is close to the ratio of connection counts (16 / 48).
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

// The fraction of all received bytes that listening socket 1 received.
fn fraction_of_b([a, b]: [u64; 2]) -> f64 {
    assert!(a + b > 0, "nothing was received");
    b as f64 / (a + b) as f64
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
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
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
            seen: _seen,
            silent: _silent,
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
    for _ in 0..9 {
        let asked = Instant::now();
        // This connection sends nothing, so it does no work after being accepted.
        let (client, _, _) = fixture.accept(0);
        delays.push(asked.elapsed());
        fixture.silent.push(client);
    }
    let delay = median(delays);
    assert!(delay < LATE, "accepting took {delay:?}");

    // Meanwhile both listening sockets' connections kept receiving.
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}
