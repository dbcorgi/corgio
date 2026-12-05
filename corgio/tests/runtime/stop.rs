//! Stopping: the handle can stop the runtime any number of times, dropping the runtime stops it and waits, and
//! if one thread panics the whole runtime stops. Moved from the old readiness-based tests (`tests/stop.rs`).
//! Whether a sleeping thread ends promptly is checked by `stop_ends_idle_threads_promptly` in `runtime`.
//!
//! Stopping to listen: the listening sockets close, connections already accepted keep working (including ones
//! on their way to another thread), and calling it again or after stop does nothing.

use crate::common::{send_bytes, Seen, Server, TIMEOUT};
use corgio::{Balance, Builder, Completion, Context, Handler, Sock};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const THREADS: usize = 4;
// The bound for "promptly". Waking a sleeping thread and ending it usually takes less than 1 millisecond. It is
// set generously to allow for slow CI.
const PROMPT: Duration = Duration::from_secs(2);

// A handler that counts how many times it is dropped. It panics when it receives a message.
struct Probe {
    dropped: Arc<AtomicUsize>,
}

impl Handler for Probe {
    type Message = &'static str;

    fn accepted(&mut self, _cx: &mut Context<'_, Self::Message>, _listener: usize, _sock: Sock) {}

    fn completed(
        &mut self,
        _cx: &mut Context<'_, Self::Message>,
        _token: u64,
        _completion: Completion,
    ) {
    }

    fn message(&mut self, _cx: &mut Context<'_, Self::Message>, message: &'static str) {
        panic!("{message}");
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Relaxed);
    }
}

fn start() -> (corgio::Runtime<&'static str>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&dropped);
    let runtime = Builder::new()
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Probe {
            dropped: Arc::clone(&counter),
        })
        .unwrap();
    (runtime, dropped)
}

#[test]
fn stop_is_idempotent_and_works_from_a_handle() {
    let (runtime, dropped) = start();
    let handle = runtime.handle().clone();
    // Instead of the thread blocked in join, another thread stops the runtime with the handle.
    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        handle.stop();
        handle.stop();
    });
    runtime.join().unwrap();
    stopper.join().unwrap();
    assert_eq!(dropped.load(Relaxed), THREADS);
}

#[test]
fn dropping_the_runtime_stops_and_joins() {
    let (runtime, dropped) = start();
    let begin = Instant::now();
    drop(runtime);
    assert!(begin.elapsed() < PROMPT);
    assert_eq!(dropped.load(Relaxed), THREADS);
}

#[test]
fn handler_panic_stops_every_thread_and_resurfaces_in_join() {
    let (runtime, dropped) = start();
    runtime
        .handle()
        .send(1, "deliberate panic in a handler (expected by the test)")
        .unwrap();

    // Nobody calls stop, but the panicking thread stops the rest, so join returns.
    let begin = Instant::now();
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    assert!(begin.elapsed() < PROMPT);

    let payload = joined.expect_err("join re-raises the handler's panic");
    let message = payload.downcast_ref::<String>().expect("panic message");
    assert!(message.contains("deliberate panic"));
    assert_eq!(dropped.load(Relaxed), THREADS);
}

// Connects to `addr` until the OS refuses, which means the thread owning that listening socket closed it. The
// threads close their listening sockets after `stop_listening` returns, so a connection may still succeed before
// that (it is dropped right away), or be reset when the kernel completed it just before the listening socket
// closed.
fn wait_refused(addr: SocketAddr) {
    let deadline = Instant::now() + TIMEOUT;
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
            Instant::now() < deadline,
            "{addr} still accepts connections"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

// The next thing the handler saw, skipping connections accepted while waiting for the refusal.
fn next_skipping_accepts(server: &Server) -> Seen {
    loop {
        match server.next() {
            Seen::Accepted(_) => {}
            other => return other,
        }
    }
}

#[test]
fn stop_listening_refuses_new_connections_on_every_address() {
    // Two listening sockets on two threads: each thread owns one.
    let server = Server::with(
        Builder::new()
            .threads(2)
            .listen("127.0.0.1:0".parse().unwrap())
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let addrs = server.runtime.local_addrs().to_vec();
    server.runtime.stop_listening();
    for &addr in &addrs {
        wait_refused(addr);
    }
    assert_eq!(server.runtime.local_addrs(), addrs);
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn a_connection_accepted_before_stop_listening_keeps_working() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.runtime.stop_listening();
    wait_refused(server.addr());

    server.post(0, move |_t, cx| cx.recv_once(sock, 1));
    client.write_all(b"ping").unwrap();
    match next_skipping_accepts(&server) {
        Seen::Recv(1, Ok(Some(bytes)), false) => assert_eq!(bytes, b"ping"),
        other => panic!("expected the receive, got {other:?}"),
    }
    server.post(0, move |t, cx| send_bytes(t, cx, sock, b"pong", 2));
    assert!(matches!(
        next_skipping_accepts(&server),
        Seen::Sent(2, Ok(4))
    ));
    let mut reply = [0; 4];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"pong");

    server.runtime.stop();
    server.runtime.join().unwrap();
}

// Thread 0 owns the listening socket. Thread 1 is held inside a handler call, so the connections thread 0 hands
// it stay in its message queue while `stop_listening` is called. With thread 1's count rising as each one is
// handed over, `FewestSources` alternates 0, 1, 0, 1, ..., so with an odd count thread 0 accepts the last one:
// once thread 0 reports its share, every connection was accepted.
#[test]
fn connections_on_their_way_to_another_thread_are_delivered() {
    const CONNECTIONS: usize = 7;
    const OWN: usize = CONNECTIONS.div_ceil(2);
    let server = Server::with(
        Builder::new()
            .threads(2)
            .balance(Balance::FewestSources)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (entered, inside) = mpsc::channel();
    let (open, gate) = mpsc::channel::<()>();
    server.post(1, move |_t, _cx| {
        entered.send(()).unwrap();
        gate.recv_timeout(TIMEOUT).unwrap();
    });
    inside.recv_timeout(TIMEOUT).unwrap();

    let clients: Vec<TcpStream> = (0..CONNECTIONS)
        .map(|_| crate::common::connect(server.addr()))
        .collect();
    for _ in 0..OWN {
        assert!(matches!(server.next(), Seen::Accepted(_)));
    }
    server.runtime.stop_listening();
    open.send(()).unwrap();

    for _ in OWN..CONNECTIONS {
        assert!(matches!(server.next(), Seen::Accepted(_)));
    }
    assert!(server.quiet(Duration::from_millis(100)).is_none());
    drop(clients);
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn stop_listening_again_or_after_stop_does_nothing() {
    let (runtime, dropped) = start();
    let handle = runtime.handle().clone();
    runtime.stop_listening();
    handle.stop_listening();
    runtime.stop();
    runtime.stop_listening();
    handle.stop_listening();
    runtime.join().unwrap();
    assert_eq!(dropped.load(Relaxed), THREADS);
}
