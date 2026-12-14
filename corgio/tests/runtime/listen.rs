//! Listening sockets opened and closed while the runtime runs (`Handle::listen`, `Handle::close_listener`).

use crate::common::TIMEOUT;
use corgio::{Balance, Builder, Completion, Context, Handler, Runtime, Sock};
use std::io::{self, ErrorKind, Read};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

// Work to run on a runtime thread.
struct Work(Box<Task>);

// What a [`Work`] carries.
type Task = dyn for<'a> FnOnce(&mut Context<'a, Work>) + Send;

// What the handler saw: the listening socket's number and the thread it was seen on.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Accepted { listener: usize, thread: usize },
    Placed { listener: usize, thread: usize },
}

// A handler that reports accepted connections and placement questions, keeps the accepted sockets open, and
// places every connection it is asked about on thread `to`.
struct Reporter {
    seen: Sender<Seen>,
    to: usize,
}

impl Handler for Reporter {
    type Message = Work;

    fn accepted(&mut self, cx: &mut Context<'_, Work>, listener: usize, _sock: Sock) {
        let thread = cx.thread();
        self.seen.send(Seen::Accepted { listener, thread }).unwrap();
    }

    fn place(
        &mut self,
        cx: &mut Context<'_, Work>,
        listener: usize,
        _peer: SocketAddr,
    ) -> Option<usize> {
        let thread = cx.thread();
        self.seen.send(Seen::Placed { listener, thread }).unwrap();
        Some(self.to)
    }

    fn completed(&mut self, _cx: &mut Context<'_, Work>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, Work>, work: Work) {
        (work.0)(cx);
    }
}

fn local() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

// Starts a runtime whose handlers place asked-about connections on thread `to`.
fn start(builder: Builder, to: usize) -> (Runtime<Work>, Receiver<Seen>) {
    let (seen, seen_rx) = mpsc::channel();
    let runtime = builder
        .start(move |_cx| Reporter {
            seen: seen.clone(),
            to,
        })
        .unwrap();
    (runtime, seen_rx)
}

fn next(seen: &Receiver<Seen>) -> Seen {
    seen.recv_timeout(TIMEOUT).expect("the handler reports")
}

// The listening socket of the next accepted connection, skipping connections accepted on the sockets in
// `closed`. The owning thread may accept the connections `wait_refused` makes until it takes the request, and
// a connection handed to another thread is reported later still.
fn next_accepted_skipping(seen: &Receiver<Seen>, closed: &[usize]) -> usize {
    loop {
        match next(seen) {
            Seen::Accepted { listener, .. } if closed.contains(&listener) => {}
            Seen::Accepted { listener, .. } => return listener,
            other => panic!("unexpected {other:?}"),
        }
    }
}

// Waits until connecting to `addr` is refused: the owning thread closes a listening socket only when it takes
// the request. A connection the kernel completed and the close then reset is tried again. Any other error
// fails: a full backlog queue of a socket that was never closed ends in a timeout, not a refusal.
fn wait_refused(addr: SocketAddr) {
    let start = Instant::now();
    loop {
        match TcpStream::connect_timeout(&addr, TIMEOUT) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::ConnectionReset => {}
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::ConnectionRefused, "{error}");
                return;
            }
        }
        assert!(
            start.elapsed() < TIMEOUT,
            "{addr} still accepts connections"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

// Whether the peer has closed the connection: a read ends with 0 bytes or a reset, not with a timeout.
fn closed(stream: &mut TcpStream) -> bool {
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    match stream.read(&mut [0; 1]) {
        Ok(0) => true,
        Ok(_) => panic!("unexpected bytes"),
        Err(error) => !matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
    }
}

/// Catches a socket opened while running that does not accept, reports another socket's number, or whose
/// close also closes its accepted connections or the other listening sockets.
#[test]
fn a_socket_opened_while_running_accepts_until_it_is_closed() {
    let (runtime, seen) = start(Builder::new().threads(2).listen(local()), 0);
    let handle = runtime.handle().clone();

    let (number, addr) = handle.listen(local(), Balance::RoundRobin).unwrap();
    assert_eq!(number, 1);
    assert_ne!(addr.port(), 0);

    let mut kept = TcpStream::connect(addr).unwrap();
    assert!(matches!(next(&seen), Seen::Accepted { listener: 1, .. }));

    handle.close_listener(number);
    wait_refused(addr);
    assert!(!closed(&mut kept), "the accepted connection was closed");

    let _other = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    assert_eq!(next_accepted_skipping(&seen, &[number]), 0);
    // The socket opened while running is not among the addresses of the Builder's sockets.
    assert_eq!(runtime.local_addrs().len(), 1);
    assert_ne!(runtime.local_addrs()[0], addr);

    runtime.stop();
    runtime.join().unwrap();
}

/// Catches a number given again after its socket was closed, and a close of a closed or unknown number that
/// closes something else or breaks the thread.
#[test]
fn numbers_are_not_used_again_and_an_unknown_number_does_nothing() {
    let (runtime, seen) = start(Builder::new().threads(2).listen(local()), 0);
    let handle = runtime.handle().clone();

    let (first, first_addr) = handle.listen(local(), Balance::RoundRobin).unwrap();
    handle.close_listener(first);
    handle.close_listener(first);
    handle.close_listener(99);
    wait_refused(first_addr);

    let (second, second_addr) = handle.listen(local(), Balance::RoundRobin).unwrap();
    assert_eq!((first, second), (1, 2));
    let _client = TcpStream::connect(second_addr).unwrap();
    assert_eq!(next_accepted_skipping(&seen, &[first]), 2);

    // The socket given to the Builder closes the same way.
    handle.close_listener(0);
    wait_refused(runtime.local_addrs()[0]);
    let _client = TcpStream::connect(second_addr).unwrap();
    assert_eq!(next_accepted_skipping(&seen, &[first, 0]), 2);

    runtime.stop();
    runtime.join().unwrap();
}

/// Catches `stop_listening` that leaves a socket opened while running open, and `listen` that still opens one
/// afterwards.
#[test]
fn stop_listening_closes_opened_sockets_and_refuses_new_ones() {
    let (runtime, seen) = start(Builder::new().threads(2), 0);
    let handle = runtime.handle().clone();
    let (_, addr) = handle.listen(local(), Balance::RoundRobin).unwrap();
    // The owning thread has the socket once it accepts a connection on it.
    let _client = TcpStream::connect(addr).unwrap();
    assert!(matches!(next(&seen), Seen::Accepted { listener: 0, .. }));

    runtime.stop_listening();
    wait_refused(addr);
    let error = handle.listen(local(), Balance::RoundRobin).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other, "{error}");

    runtime.stop();
    runtime.join().unwrap();
}

/// Catches `listen` that still opens a socket after `stop` on a runtime that never stopped listening first.
#[test]
fn listen_after_stop_fails() {
    let (runtime, _seen) = start(Builder::new().threads(1), 0);
    let handle = runtime.handle().clone();
    runtime.stop();
    let error = handle.listen(local(), Balance::RoundRobin).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Other, "{error}");
    runtime.join().unwrap();
}

/// Catches `close_listener` called from inside a handler that does not close the socket.
#[test]
fn a_handler_closes_a_socket() {
    let (runtime, _seen) = start(Builder::new().threads(2).listen(local()), 0);
    let addr = runtime.local_addrs()[0];

    let work = Work(Box::new(|cx| cx.handle().close_listener(0)));
    assert!(runtime.handle().send(1, work).is_ok());
    wait_refused(addr);

    runtime.stop();
    runtime.join().unwrap();
}

/// Catches `listen` that hides a bind error or reports it somewhere else than its result.
#[test]
fn an_address_in_use_is_returned_by_listen() {
    let (runtime, _seen) = start(Builder::new().threads(1).listen(local()), 0);
    let taken = runtime.local_addrs()[0];

    let error: io::Error = runtime
        .handle()
        .listen(taken, Balance::RoundRobin)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::AddrInUse, "{error}");

    runtime.stop();
    runtime.join().unwrap();
}

/// Catches `FewestSources` accepted on a runtime that does not count sockets, where it would place by counts
/// that are never updated, and refused on a runtime that does count.
#[test]
fn fewest_sources_needs_a_runtime_that_counts_sockets() {
    let (runtime, _seen) = start(Builder::new().threads(2).listen(local()), 0);
    let error = runtime
        .handle()
        .listen(local(), Balance::FewestSources)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error}");
    runtime.stop();
    runtime.join().unwrap();

    let counting = Builder::new()
        .threads(2)
        .listen_with(local(), Balance::FewestSources);
    let (runtime, seen) = start(counting, 0);
    let (number, addr) = runtime
        .handle()
        .listen(local(), Balance::FewestSources)
        .unwrap();
    let _client = TcpStream::connect(addr).unwrap();
    assert_eq!(
        next(&seen),
        Seen::Accepted {
            listener: number,
            thread: 0
        }
    );
    runtime.stop();
    runtime.join().unwrap();
}

/// Catches a socket opened from inside a handler that is not opened, and a `Balance::Handler` socket opened
/// while running whose connections are not asked about on the owning thread or do not go where the handler
/// says.
#[test]
fn a_handler_opens_a_socket_whose_connections_it_places() {
    // Three sockets given to the Builder, so the next number is 3 and its owner is thread 3 % 2 = 1.
    let builder = Builder::new()
        .threads(2)
        .listen(local())
        .listen(local())
        .listen(local());
    let (runtime, seen) = start(builder, 0);

    let (opened, opened_rx) = mpsc::channel();
    let work = Work(Box::new(move |cx| {
        let result = cx.handle().listen(local(), Balance::Handler);
        opened.send(result).unwrap();
    }));
    assert!(runtime.handle().send(0, work).is_ok());
    let (number, addr) = opened_rx.recv_timeout(TIMEOUT).unwrap().unwrap();
    assert_eq!(number, 3);

    let _client = TcpStream::connect(addr).unwrap();
    assert_eq!(
        next(&seen),
        Seen::Placed {
            listener: 3,
            thread: 1
        }
    );
    assert_eq!(
        next(&seen),
        Seen::Accepted {
            listener: 3,
            thread: 0
        }
    );

    runtime.stop();
    runtime.join().unwrap();
}

// What `Refuser` saw.
#[derive(Debug, PartialEq, Eq)]
enum Flood {
    Kept,
    Blocked,
    Closed,
    Byte,
}

// A handler that keeps the first connection it accepts and receives on it, and closes every later one at once,
// as a server under load does. A message holds the thread until the sender lets it go and the kept connection
// holds a byte.
struct Refuser {
    seen: Sender<Flood>,
    kept: Option<Sock>,
}

impl Handler for Refuser {
    type Message = Receiver<()>;

    fn accepted(&mut self, cx: &mut Context<'_, Receiver<()>>, _listener: usize, sock: Sock) {
        if self.kept.is_none() {
            self.kept = Some(sock);
            cx.recv_vectored(sock, 7);
            self.seen.send(Flood::Kept).unwrap();
        } else {
            cx.close(sock, 1);
        }
    }

    fn completed(
        &mut self,
        cx: &mut Context<'_, Receiver<()>>,
        token: u64,
        completion: Completion,
    ) {
        match (token, completion) {
            (7, Completion::Recv(Ok(Some(buf)), _)) => {
                cx.release(buf);
                self.seen.send(Flood::Byte).unwrap();
            }
            (1, Completion::Done(_)) => self.seen.send(Flood::Closed).unwrap(),
            (_, other) => panic!("unexpected completion: {other:?}"),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Receiver<()>>, release: Receiver<()>) {
        self.seen.send(Flood::Blocked).unwrap();
        let _ = release.recv_timeout(TIMEOUT);
        // The byte was written before the release, but under load it can reach the socket after the next Poll.
        // Seeing it here, before Poll runs, makes that Poll report it with the connections.
        let kept = self.kept.expect("the kept connection came first");
        let deadline = Instant::now() + TIMEOUT;
        let mut byte = [std::mem::MaybeUninit::<u8>::uninit()];
        loop {
            match socket2::SockRef::from(&cx.socket(kept).unwrap()).peek(&mut byte) {
                Ok(1) => break,
                Ok(_) => panic!("the kept connection ended"),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                Err(e) => panic!("peek: {e}"),
            }
            assert!(Instant::now() < deadline, "the byte never arrived");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Catches connections accepted and closed on several listening sockets that fill the round with their
/// completions: the sockets would not be read while that lasts, and the completions would pile up.
#[test]
fn closing_a_flood_of_connections_does_not_hold_up_a_socket_read() {
    use std::io::Write;

    const LISTENERS: usize = 3;
    // Fewer than the shortest listen backlog the tests meet (128 on macOS), so every connect completes.
    const PER_LISTENER: usize = 100;
    let (seen, events) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Refuser {
            seen: seen.clone(),
            kept: None,
        })
        .unwrap();
    let handle = runtime.handle().clone();

    let mut kept = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), Flood::Kept);

    // The thread is held while the flood's listening sockets open and every connection and the byte arrive. The
    // sockets opened with `Handle::listen` accept in the first round after the release without waiting for Poll
    // to report them, and the handler sees the byte in the socket before it lets the thread go, so the Poll of
    // that round reports it: that round finds them all whatever Poll batches.
    let (release, held) = mpsc::channel();
    assert!(handle.send(0, held).is_ok());
    assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), Flood::Blocked);
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let addrs: Vec<SocketAddr> = (0..LISTENERS)
        .map(|_| handle.listen(any, Balance::RoundRobin).unwrap().1)
        .collect();
    let clients: Vec<TcpStream> = addrs
        .iter()
        .flat_map(|&addr| (0..PER_LISTENER).map(move |_| TcpStream::connect(addr).unwrap()))
        .collect();
    kept.write_all(b"x").unwrap();
    release.send(()).unwrap();

    let mut closed_before = 0;
    loop {
        match events.recv_timeout(TIMEOUT).unwrap() {
            Flood::Closed => closed_before += 1,
            Flood::Byte => break,
            other => panic!("unexpected: {other:?}"),
        }
    }
    // The first round after the release accepts until accepting has made 128 completions and reads the byte
    // behind them. Before the fix that round accepted 64 on every socket (192 here), and with more sockets
    // closed the round to reads.
    assert!(
        closed_before <= 128,
        "{closed_before} closed connections were delivered before the byte"
    );

    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}

// What `Rotation` saw.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    // The thread is held by a message.
    Held,
    // A connection was accepted on this listening socket (and closed at once).
    Accepted(usize),
    // A round that delivered something ended.
    Round,
}

// A handler that closes every connection it accepts at once and reports the listening socket it came from. A
// message holds the thread until the sender lets it go.
struct Rotation {
    seen: Sender<Turn>,
}

impl Handler for Rotation {
    type Message = Receiver<()>;

    fn accepted(&mut self, cx: &mut Context<'_, Receiver<()>>, listener: usize, sock: Sock) {
        self.seen.send(Turn::Accepted(listener)).unwrap();
        cx.close(sock, 1);
    }

    fn completed(
        &mut self,
        _cx: &mut Context<'_, Receiver<()>>,
        _token: u64,
        _completion: Completion,
    ) {
    }

    fn message(&mut self, _cx: &mut Context<'_, Receiver<()>>, release: Receiver<()>) {
        self.seen.send(Turn::Held).unwrap();
        let _ = release.recv_timeout(TIMEOUT);
    }

    fn after_completions(&mut self, _cx: &mut Context<'_, Receiver<()>>) {
        self.seen.send(Turn::Round).unwrap();
    }
}

/// Catches a round's room for accepting used up by the sockets in front: two sockets that fill it every round
/// (64 connections each, closed at once) kept the third from accepting until they ran dry. The socket left out of
/// a round must accept first in the next.
///
/// The sockets are opened with `Handle::listen` while the thread is held, so they are registered together and
/// accept in the next round without waiting for Poll to report them: the test does not depend on how Poll batches
/// their events.
#[test]
fn the_listening_socket_left_out_of_a_round_accepts_first_in_the_next() {
    let (seen, turns) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Rotation { seen: seen.clone() })
        .unwrap();
    let handle = runtime.handle().clone();
    let (release, held) = mpsc::channel();
    assert!(handle.send(0, held).is_ok());
    assert_eq!(turns.recv_timeout(TIMEOUT).unwrap(), Turn::Held);
    // The round that took the message ends after the release.
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut sockets = Vec::new();
    for _ in 0..3 {
        sockets.push(handle.listen(any, Balance::RoundRobin).unwrap());
    }
    // Fewer than the shortest listen backlog the tests meet (128 on macOS), so every connect completes.
    let mut clients = Vec::new();
    for (&(_, addr), count) in sockets.iter().zip([100, 100, 1]) {
        for _ in 0..count {
            clients.push(TcpStream::connect(addr).unwrap());
        }
    }
    release.send(()).unwrap();

    // Every accept and every end of a round, until all 201 connections are accepted. Rounds that deliver
    // nothing are not reported.
    let mut turns_seen = Vec::new();
    let mut accepted = 0;
    while accepted < 201 {
        let turn = turns.recv_timeout(TIMEOUT).unwrap();
        accepted += usize::from(matches!(turn, Turn::Accepted(_)));
        turns_seen.push(turn);
    }
    // The round of the message, then a round that accepts 64 on each of the first two sockets, 128 in all, which
    // is the room accepting has in a round; the third socket goes first in the round after.
    let third = sockets[2].0;
    let first_round: Vec<&Turn> = turns_seen
        .iter()
        .skip_while(|turn| **turn == Turn::Round)
        .take(130)
        .collect();
    assert!(
        first_round[..128]
            .iter()
            .all(|turn| matches!(turn, Turn::Accepted(listener) if *listener != third)),
        "{turns_seen:?}"
    );
    assert_eq!(first_round[128], &Turn::Round, "{turns_seen:?}");
    assert_eq!(first_round[129], &Turn::Accepted(third), "{turns_seen:?}");
    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}
