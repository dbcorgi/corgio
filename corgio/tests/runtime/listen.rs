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
// as a server under load does. A message holds the thread until the sender lets it go.
struct Refuser {
    seen: Sender<Flood>,
    kept: Option<Sock>,
}

impl Handler for Refuser {
    type Message = Receiver<()>;

    fn accepted(&mut self, cx: &mut Context<'_, Receiver<()>>, _listener: usize, sock: Sock) {
        if self.kept.is_none() {
            self.kept = Some(sock);
            cx.recv(sock, 7);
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

    fn message(&mut self, _cx: &mut Context<'_, Receiver<()>>, release: Receiver<()>) {
        self.seen.send(Flood::Blocked).unwrap();
        let _ = release.recv_timeout(TIMEOUT);
    }
}

/// Catches connections accepted and closed on several listening sockets that fill the round with their
/// completions: the sockets would not be read while that lasts, and the completions would pile up.
#[test]
fn closing_a_flood_of_connections_does_not_hold_up_a_socket_read() {
    use std::io::Write;

    const LISTENERS: usize = 5;
    // Fewer than the shortest listen backlog the tests meet (128 on macOS), so every connect completes.
    const PER_LISTENER: usize = 100;
    let mut builder = Builder::new().threads(1).listen_backlog(1024);
    for _ in 0..LISTENERS {
        builder = builder.listen("127.0.0.1:0".parse().unwrap());
    }
    let (seen, events) = mpsc::channel();
    let runtime = builder
        .start(move |_cx| Refuser {
            seen: seen.clone(),
            kept: None,
        })
        .unwrap();
    let addrs: Vec<SocketAddr> = runtime.local_addrs().to_vec();

    let mut kept = TcpStream::connect(addrs[0]).unwrap();
    assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), Flood::Kept);

    // The thread is held while the byte and every connection arrive, so the next round finds them all at once.
    let (release, held) = mpsc::channel();
    assert!(runtime.handle().send(0, held).is_ok());
    assert_eq!(events.recv_timeout(TIMEOUT).unwrap(), Flood::Blocked);
    kept.write_all(b"x").unwrap();
    let clients: Vec<TcpStream> = addrs
        .iter()
        .flat_map(|&addr| (0..PER_LISTENER).map(move |_| TcpStream::connect(addr).unwrap()))
        .collect();
    release.send(()).unwrap();

    let mut closed_before = 0;
    loop {
        match events.recv_timeout(TIMEOUT).unwrap() {
            Flood::Closed => closed_before += 1,
            Flood::Byte => break,
            other => panic!("unexpected: {other:?}"),
        }
    }
    // Before the fix all 500 came first: 320 accepted in the first round closed the round to reads.
    assert!(
        closed_before < 256,
        "{closed_before} closed connections were delivered before the byte"
    );

    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}
