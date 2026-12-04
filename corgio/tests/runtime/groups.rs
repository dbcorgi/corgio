//! Groups and shares: a thread with two or more groups with receives armed divides the bytes received in a round
//! by the groups' shares, keeps the rules for removing groups and moving sockets, and neither cuts off armed
//! receives nor loses bytes when the way of dividing changes.
//!
//! The share division rules themselves are checked by I/O-free unit tests (`flows::tests`), and whether a flow
//! is removed for every receive that ends is checked by in-crate tests (`poll::run::tests`). Here everything runs
//! end to end over loopback connections and is checked within generous bounds.

use crate::common::{builder, connect, TIMEOUT};
use corgio::{Completion, Context, Handler, Sock, TimerId};
use corgio::{Group, Runtime, DEFAULT_SHARE};
use std::io::{self, ErrorKind, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

// The window over which share ratios are measured.
const WINDOW: Duration = Duration::from_millis(600);
// The bytes the peer writes at once.
const CHUNK: usize = 64 * 1024;

struct Job(Box<Work>);

type Work = dyn for<'a> FnOnce(&mut Split, &mut Context<'a, Job>) + Send;

// One accepted connection. Its number (its position in `Conns`) is the connection's receive token.
struct Conn {
    listener: usize,
    // Whether to keep the received bytes.
    keep: bool,
    data: Vec<u8>,
    // The number of bytes received.
    received: u64,
}

#[derive(Debug)]
enum Seen {
    // (listening socket number, connection number, socket)
    Accepted(usize, u64, Sock),
    // The receive ended (`more` is false). `Ok(None)` on EOF, `Ok(Some(byte count))` if it ended with a buffer.
    Ended(u64, io::Result<Option<usize>>),
    Done(u64, io::Result<()>),
    // The timer fired at this time.
    Fired(Instant),
}

// A handler that keeps one group per listening socket (number 0 and 1) and puts accepted connections into that
// group. On connections of a listening socket with `arm` on, it arms a continuous receive right away. It returns
// received buffers right away and counts the bytes received per listening socket.
struct Split {
    groups: [Group; 2],
    arm: [bool; 2],
    conns: Vec<Conn>,
    bytes: Arc<[AtomicU64; 2]>,
    seen: Sender<Seen>,
}

impl Handler for Split {
    type Message = Job;

    fn accepted(&mut self, cx: &mut Context<'_, Job>, listener: usize, sock: Sock) {
        cx.set_group(sock, self.groups[listener]).unwrap();
        let token = self.conns.len() as u64;
        self.conns.push(Conn {
            listener,
            keep: false,
            data: Vec::new(),
            received: 0,
        });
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
                let conn = &mut self.conns[token as usize];
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let len = buf.len();
                        if conn.keep {
                            conn.data.extend_from_slice(&cx.bytes(&buf));
                        }
                        cx.release(buf);
                        conn.received += len as u64;
                        self.bytes[conn.listener].fetch_add(len as u64, Relaxed);
                        len
                    })
                });
                if !more {
                    self.seen.send(Seen::Ended(token, result)).unwrap();
                }
            }
            Completion::Sent(_) => unreachable!("nothing is sent"),
            Completion::Done(result) => self.seen.send(Seen::Done(token, result)).unwrap(),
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

// Starts with one thread and two listening sockets. With `shares`, it creates a group with that share per listen
// socket; without it, no groups are created and every connection is in the default group.
fn start(shares: Option<[u32; 2]>, arm: [bool; 2]) -> Fixture {
    // Even if an earlier test fails while holding the lock, later tests still run.
    let serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let bytes = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    let (seen, seen_rx) = mpsc::channel();
    let counted = Arc::clone(&bytes);
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = builder()
        .threads(1)
        .listen(any)
        .listen(any)
        .start(move |cx| Split {
            groups: match shares {
                Some(shares) => shares.map(|share| cx.create_group(share).unwrap()),
                None => [Group::default(); 2],
            },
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
    assert!(a > 0, "group A received nothing");
    b as f64 / a as f64
}

// The defect this test catches: shares are not used to divide received bytes.
//
// A socket is read only once per round, and a read returns between one buffer (16 KiB) and `read_size` (64 KiB)
// depending on how much the kernel's receive buffer holds (about 32 KiB a read on Linux 7.0, whose receive
// buffers start small). Shares divide only when each group's sockets can fill its share of a round's bytes (`R`,
// 512 KiB): three quarters of it here. So each group gets 32 connections, enough even at 16 KiB a read.
#[test]
fn shares_one_to_three_divide_the_bytes_one_to_three() {
    let mut fixture = start(Some([100, 300]), [true; 2]);
    fixture.pour(0, 32);
    fixture.pour(1, 32);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let shared = ratio(got);

    let mut fixture = start(Some([100, 100]), [true; 2]);
    fixture.pour(0, 32);
    fixture.pour(1, 32);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let even = ratio(got);

    assert!((2.0..4.5).contains(&shared), "1:3 gave B/A = {shared:.2}");
    assert!((0.6..1.6).contains(&even), "1:1 gave B/A = {even:.2}");
}

// The defect this test catches: shares are not divided; sockets rather than groups are read in turn.
//
// B has enough connections to fill its share in a round (half of `R`) even when a read returns only one buffer
// (16 KiB): 16 connections. A group with fewer connections gets only one read per socket per round. A has three
// times as many.
#[test]
fn equal_shares_divide_the_bytes_by_group_not_by_connection() {
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 48);
    fixture.pour(1, 16);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let grouped = ratio(got);

    let mut fixture = start(None, [true; 2]);
    fixture.pour(0, 48);
    fixture.pour(1, 16);
    let got = fixture.received_during(WINDOW, true);
    fixture.stop();
    let ungrouped = ratio(got);

    assert!(
        (0.5..2.0).contains(&grouped),
        "groups gave B/A = {grouped:.2}"
    );
    // Without groups each connection gets one read, so it is close to the ratio of connection counts (16 / 48).
    assert!(
        (0.2..0.5).contains(&ungrouped),
        "no groups gave B/A = {ungrouped:.2}"
    );
}

// The defect this test catches: reading more in a round than the runtime delivers in a round.
//
// 80 connections pour without groups, and the handler returns every buffer right away. If the completions the
// runtime has read but not yet delivered pile up, they hold the whole pool and receives end with `ENOBUFS`
// although the handler holds nothing. No receive may end.
#[test]
fn many_pouring_connections_keep_their_receives() {
    let mut fixture = start(None, [true; 2]);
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
    fixture.stop();
    assert!(ended.is_empty(), "receives ended: {ended:?}");
}

// The defect this test catches: leaving an idle group's share of a round's bytes unused.
//
// A gets enough connections to fill a round's bytes (8). The shares are equal. If idle B's share were left
// unused, A would receive half. Within one runtime, B's receive is armed (shares divide) and cut off (no
// division) while adjacent windows are measured in turn; the ratio (dividing / not dividing) is taken for each
// adjacent pair, and their median is checked. The pairs alternate in ABBA order (dividing, not dividing, not
// dividing, dividing, …) so that a trend in other processes' load over time does not lean to one side.
#[test]
fn a_group_alone_with_data_receives_as_much_as_without_the_other_group() {
    // The number of adjacent window pairs. It is even so that the ABBA pattern comes out evenly.
    const PAIRS: usize = 6;
    // The token of the request that cuts off B's receive.
    const CANCEL: u64 = 1 << 20;
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 8);
    // B's peer sends nothing. While a receive is armed, the two groups divide by share.
    let (client, token, sock) = fixture.accept(1);
    fixture.silent.push(client);
    // Waits until receiving starts (so the first window does not measure the starting rounds).
    fixture.received_during(Duration::ZERO, false);
    let measure = |fixture: &Fixture| {
        let before = fixture.received()[0];
        thread::sleep(WINDOW);
        fixture.received()[0] - before
    };
    // Cuts off B's receive (A is the only group with flow, so there is no division).
    let cancel = |fixture: &mut Fixture| {
        fixture.call(move |_split, cx| cx.cancel_recv(sock, CANCEL));
        for _ in 0..2 {
            match fixture.next() {
                Seen::Ended(at, Err(_)) if at == token => {}
                Seen::Done(CANCEL, Ok(())) => {}
                other => panic!("{other:?}"),
            }
        }
    };
    // Pairs of (dividing, not dividing). Even-numbered pairs start with B's receive armed, odd-numbered ones with
    // it cut off.
    let mut pairs = Vec::new();
    for pair in 0..PAIRS {
        if pair % 2 == 0 {
            let alone = measure(&fixture);
            cancel(&mut fixture);
            pairs.push((alone, measure(&fixture)));
        } else {
            let only = measure(&fixture);
            fixture.call(move |_split, cx| cx.recv(sock, token));
            pairs.push((measure(&fixture), only));
        }
    }
    fixture.stop();
    let mut parts: Vec<f64> = pairs
        .iter()
        .map(|&(alone, only)| alone as f64 / only as f64)
        .collect();
    parts.sort_unstable_by(f64::total_cmp);
    let part = (parts[PAIRS / 2 - 1] + parts[PAIRS / 2]) / 2.0;
    assert!(
        part >= 0.7,
        "with an idle group A got {part:.2} of its bytes (pairs (alone, only) {pairs:?}, parts {parts:.2?})"
    );
}

fn kind<T>(result: io::Result<T>) -> Option<ErrorKind> {
    result.err().map(|error| error.kind())
}

// The defects this test catches: removing a group that still has sockets drops that group's queue; moving a
// socket with a receive armed throws off the flow count.
#[test]
fn groups_are_removed_only_when_empty_and_sockets_move_only_without_a_receive() {
    let fixture = start(Some([DEFAULT_SHARE; 2]), [true, false]);
    let (mut client, token, sock) = fixture.accept(0);

    // The default group cannot be removed.
    let refused = fixture.call(|_split, cx| kind(cx.remove_group(Group::default())));
    assert_eq!(refused, Some(ErrorKind::InvalidInput));

    // A group with a socket in it cannot be removed, and that socket keeps receiving.
    let refused = fixture.call(|split, cx| kind(cx.remove_group(split.groups[0])));
    assert_eq!(refused, Some(ErrorKind::ResourceBusy));
    client.write_all(b"still").unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while fixture.received()[0] < 5 {
        assert!(Instant::now() < deadline, "the socket stopped receiving");
        thread::sleep(Duration::from_millis(5));
    }

    // A socket with a receive armed cannot be moved, and the receive continues.
    let refused = fixture.call(move |split, cx| kind(cx.set_group(sock, split.groups[1])));
    assert_eq!(refused, Some(ErrorKind::ResourceBusy));
    client.write_all(b"more").unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while fixture.received()[0] < 9 {
        assert!(
            Instant::now() < deadline,
            "the receive ended after set_group"
        );
        thread::sleep(Duration::from_millis(5));
    }

    // After closing, it can be removed. The armed receive ends as cancelled.
    fixture.call(move |_split, cx| cx.close(sock, 100));
    match fixture.next() {
        Seen::Ended(t, Err(_)) if t == token => {}
        other => panic!("{other:?}"),
    }
    match fixture.next() {
        Seen::Done(100, Ok(())) => {}
        other => panic!("{other:?}"),
    }
    let removed = fixture.call(|split, cx| cx.remove_group(split.groups[0]).is_ok());
    assert!(removed);

    // A removed number cannot have its share changed or take sockets.
    let (_other, _, other) = fixture.accept(1);
    let dead = fixture.call(move |split, cx| {
        let group = split.groups[0];
        (
            kind(cx.set_share(group, DEFAULT_SHARE)),
            kind(cx.set_group(other, group)),
            kind(cx.remove_group(group)),
        )
    });
    assert_eq!(
        dead,
        (
            Some(ErrorKind::NotFound),
            Some(ErrorKind::NotFound),
            Some(ErrorKind::NotFound)
        )
    );
    fixture.stop();
}

// The defects this test catches: ending an armed continuous receive when the way of dividing changes; losing
// sockets in a group queue; reading one socket twice in the same round so that byte order changes.
#[test]
fn switching_the_way_of_reading_keeps_the_receive_and_every_byte() {
    const LEN: usize = 1024 * 1024;
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true, false]);
    let (client, token, _sock) = fixture.accept(0);
    fixture.call(move |split, _cx| split.conns[token as usize].keep = true);
    let (_quiet, quiet_token, quiet) = fixture.accept(1);
    // Adds more connections that write without pause to group A. While dividing, some sockets cannot all be read
    // in one round and stay in the group queue, and when division stops those sockets must go back to the read
    // queue.
    fixture.pour(0, 16);

    let payload: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let expected = payload.clone();
    let writer = thread::spawn(move || {
        let mut client = client;
        // Writes in small pieces so that B's receive is armed and released several times during the writes.
        for chunk in payload.chunks(LEN / 64) {
            client.write_all(chunk).unwrap();
            thread::sleep(Duration::from_millis(2));
        }
        client.shutdown(Shutdown::Write).unwrap();
    });

    // Arms a receive on B (dividing) and cancels it (not dividing) ten times.
    for round in 0..10u64 {
        fixture.call(move |_split, cx| cx.recv(quiet, quiet_token));
        thread::sleep(Duration::from_millis(5));
        fixture.call(move |_split, cx| cx.cancel_recv(quiet, 1000 + round));
        thread::sleep(Duration::from_millis(5));
    }
    writer.join().unwrap();

    // A's receive ends only with a single EOF, and B's receives end only by cancellation.
    let mut a_ended = Vec::new();
    let mut b_canceled = 0;
    let mut cancels = 0;
    while a_ended.is_empty() || b_canceled < 10 || cancels < 10 {
        match fixture.next() {
            Seen::Ended(t, result) if t == token => a_ended.push(result),
            Seen::Ended(t, Err(_)) if t == quiet_token => b_canceled += 1,
            Seen::Done(t, Ok(())) if (1000..1010).contains(&t) => cancels += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(
        matches!(a_ended.as_slice(), [Ok(None)]),
        "A's receive ended with {a_ended:?}"
    );
    let data =
        fixture.call(move |split, _cx| std::mem::take(&mut split.conns[token as usize].data));
    assert!(
        data.len() == LEN && data == expected,
        "A got {} bytes that differ",
        data.len()
    );

    // Even after division stops, all of A's connections that write without pause keep receiving. If a socket left
    // in the group queue were lost, it would never be read again.
    let counts = |split: &mut Split, _cx: &mut Context<'_, Job>| -> Vec<u64> {
        split.conns.iter().map(|conn| conn.received).collect()
    };
    let before = fixture.call(counts);
    thread::sleep(Duration::from_millis(200));
    let after = fixture.call(counts);
    // Number 0 is the connection that has finished sending, number 1 is B.
    let stuck: Vec<usize> = (2..after.len())
        .filter(|&at| after[at] == before[at])
        .collect();
    assert!(stuck.is_empty(), "connections {stuck:?} stopped receiving");
    fixture.stop();
}

// The three below were moved from the old readiness-based tests (`tests/shares.rs`). There, handler call time
// was divided; here, received bytes are divided. `changed_share_changes_the_division`, moved from the same
// place, must count only rounds that reach the cap, so it lives in the in-crate tests (`poll::run::group_tests`).

// The fraction of all received bytes that group B received.
fn fraction_of_b([a, b]: [u64; 2]) -> f64 {
    assert!(a + b > 0, "nothing was received");
    b as f64 / (a + b) as f64
}

// The median. It is not swayed by occasional long delays (when the thread loses the CPU).
fn median(mut delays: Vec<Duration>) -> Duration {
    delays.sort();
    delays[delays.len() / 2]
}

// Gives two groups with equal shares more connections that write without pause than it takes to fill a round's
// bytes (`R`, 8 reads) (16 per group), so the thread keeps receiving and dividing by share without pause.
fn saturated() -> Fixture {
    let mut fixture = start(Some([DEFAULT_SHARE; 2]), [true; 2]);
    fixture.pour(0, 24);
    fixture.pour(1, 16);
    fixture.received_during(Duration::from_millis(50), true);
    fixture
}

// The defect this test catches: timers and messages get pushed behind receives while dividing by share.
#[test]
fn timer_and_message_are_not_held_up_by_saturated_groups() {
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

    // Meanwhile both groups kept receiving.
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}

// The defect this test catches: the stop flag is seen late while dividing by share.
#[test]
fn stop_is_not_held_up_by_saturated_groups() {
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

// The defect this test catches: new connections are accepted late while dividing by share.
#[test]
fn new_connections_are_accepted_while_groups_are_saturated() {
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

    // Meanwhile both groups kept receiving.
    let single = fraction_of_b(fixture.received_during(Duration::from_millis(300), true));
    assert!((0.3..0.7).contains(&single), "got {single}");
    fixture.stop();
}
