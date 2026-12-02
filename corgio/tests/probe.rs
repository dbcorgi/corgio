//! TEMPORARY DIAGNOSTICS (removed before the final state): prints what this OS does.

mod common;

use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Handler, Id, Ready};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq)]
enum Style {
    // read on every event, whatever it says
    ReadAlways,
    // read only when the event says readable
    ReadOnReadable,
}

struct Probe {
    style: Style,
    interest: Interest,
    calls: Arc<AtomicUsize>,
    readable: Arc<AtomicUsize>,
    writable: Arc<AtomicUsize>,
    conns: Vec<(Id, TcpStream)>,
}

impl Handler for Probe {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _l: usize,
        mut stream: TcpStream,
        _p: SocketAddr,
    ) {
        let id = cx.register(&mut stream, self.interest).unwrap();
        self.conns.push((id, stream));
    }

    fn ready(&mut self, _cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        self.calls.fetch_add(1, Relaxed);
        if ready.is_readable() {
            self.readable.fetch_add(1, Relaxed);
        }
        if ready.is_writable() {
            self.writable.fetch_add(1, Relaxed);
        }
        if self.style == Style::ReadOnReadable && !ready.is_readable() {
            return;
        }
        let (_, stream) = self.conns.iter_mut().find(|(own, _)| *own == id).unwrap();
        let mut buf = [0; 4096];
        loop {
            match stream.read(&mut buf) {
                Ok(0) => return,
                Ok(n) => assert_eq!(stream.write(&buf[..n]).unwrap(), n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) => panic!("read: {e}"),
            }
        }
    }
}

fn idle_calls(style: Style, interest: Interest, name: &str) {
    let calls = Arc::new(AtomicUsize::new(0));
    let readable = Arc::new(AtomicUsize::new(0));
    let writable = Arc::new(AtomicUsize::new(0));
    let counters = (
        Arc::clone(&calls),
        Arc::clone(&readable),
        Arc::clone(&writable),
    );
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Probe {
            style,
            interest,
            calls: Arc::clone(&counters.0),
            readable: Arc::clone(&counters.1),
            writable: Arc::clone(&counters.2),
            conns: Vec::new(),
        })
        .unwrap();
    let mut client = common::connect(runtime.local_addrs()[0]);
    client.write_all(b"ping").unwrap();
    let mut reply = [0; 4];
    client.read_exact(&mut reply).unwrap();
    thread::sleep(Duration::from_millis(100));
    let before = (
        calls.load(Relaxed),
        readable.load(Relaxed),
        writable.load(Relaxed),
    );
    thread::sleep(Duration::from_millis(500));
    let after = (
        calls.load(Relaxed),
        readable.load(Relaxed),
        writable.load(Relaxed),
    );
    println!(
        "PROBE idle {name}: before(calls,r,w)={before:?} after 500ms idle={after:?} idle_calls={}",
        after.0 - before.0
    );
    // second exchange
    client.write_all(b"pong").unwrap();
    client.read_exact(&mut reply).unwrap();
    thread::sleep(Duration::from_millis(100));
    let third = (
        calls.load(Relaxed),
        readable.load(Relaxed),
        writable.load(Relaxed),
    );
    println!("PROBE idle {name}: after second exchange={third:?}");
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn probe_idle_calls() {
    let both = Interest::READABLE | Interest::WRITABLE;
    idle_calls(Style::ReadAlways, both, "both/read-always");
    idle_calls(Style::ReadOnReadable, both, "both/read-on-readable");
    idle_calls(
        Style::ReadAlways,
        Interest::READABLE,
        "readable/read-always",
    );
}

#[test]
fn probe_error_kinds() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    // pending / refused non-blocking connect
    let stream = TcpStream::connect(addr).unwrap();
    println!(
        "PROBE connect right after: take_error={:?} peer_addr={:?}",
        stream.take_error(),
        stream.peer_addr().map_err(|e| (e.kind(), e.raw_os_error()))
    );
    let (mut accepted, _) = listener.accept().unwrap();
    thread::sleep(Duration::from_millis(100));
    println!(
        "PROBE connect after 100ms: take_error={:?} peer_addr={:?}",
        stream.take_error(),
        stream.peer_addr().map_err(|e| (e.kind(), e.raw_os_error()))
    );

    // write after the local write half was closed
    let mut stream = stream;
    stream.shutdown(Shutdown::Write).unwrap();
    let wrote = stream.write(b"x");
    println!(
        "PROBE write after shutdown(Write): {:?}",
        wrote.map_err(|e| (e.kind(), e.raw_os_error()))
    );
    // the peer sees EOF, can still send, and we can still read
    let mut buf = [0; 8];
    accepted
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    println!(
        "PROBE peer read after our shutdown(Write): {:?}",
        accepted.read(&mut buf)
    );
    accepted.write_all(b"still").unwrap();
    thread::sleep(Duration::from_millis(100));
    println!(
        "PROBE read after shutdown(Write): {:?}",
        stream
            .read(&mut buf)
            .map_err(|e| (e.kind(), e.raw_os_error()))
    );
    // read after the peer closed without reading / abortive
    drop(accepted);
    thread::sleep(Duration::from_millis(100));
    println!(
        "PROBE read after peer closed: {:?}",
        stream
            .read(&mut buf)
            .map_err(|e| (e.kind(), e.raw_os_error()))
    );

    // connect to a closed port
    drop(listener);
    let refused = TcpStream::connect(addr);
    match refused {
        Ok(refused) => {
            for wait in [0, 500, 1500, 3000] {
                thread::sleep(Duration::from_millis(wait));
                println!(
                    "PROBE refused connect after +{wait}ms: take_error={:?} peer_addr={:?}",
                    refused
                        .take_error()
                        .map(|e| e.map(|e| (e.kind(), e.raw_os_error()))),
                    refused
                        .peer_addr()
                        .map_err(|e| (e.kind(), e.raw_os_error()))
                );
            }
        }
        Err(e) => println!(
            "PROBE refused connect: connect() itself failed {:?}",
            (e.kind(), e.raw_os_error())
        ),
    }

    // nodelay on a fresh accepted stream and a from_std stream
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let std_stream = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    std_stream.set_nonblocking(true).unwrap();
    let mio_stream = TcpStream::from_std(std_stream);
    mio_stream.set_nodelay(true).unwrap();
    println!(
        "PROBE nodelay on from_std stream: {:?}",
        mio_stream.nodelay()
    );

    // how much does one non-blocking write take when the peer does not read, and what does the next one say
    let (peer, _) = listener.accept().unwrap();
    let mut mio_stream = mio_stream;
    for len in [1024 * 1024, 16 * 1024, 1] {
        println!(
            "PROBE non-blocking write of {len} bytes, peer not reading: {:?}",
            mio_stream
                .write(&vec![0; len])
                .map_err(|e| (e.kind(), e.raw_os_error()))
        );
    }
    drop(peer);

    // poll timeout granularity
    let mut poll = corgio::mio::Poll::new().unwrap();
    let mut events = corgio::mio::Events::with_capacity(8);
    for micros in [0u64, 300, 1_000, 1_300, 5_000, 20_000] {
        let mut waits = Vec::new();
        for _ in 0..5 {
            let started = Instant::now();
            poll.poll(&mut events, Some(Duration::from_micros(micros)))
                .unwrap();
            waits.push(started.elapsed().as_micros());
        }
        println!("PROBE poll timeout {micros}us waited(us)={waits:?}");
    }
}

// half-close from a std client against a plain std echo server (no corgio): which step fails, and when
fn half_close_client(addr: SocketAddr, label: &str, on_clone: bool, len: usize) {
    let sent = vec![7u8; len];
    let mut reader = common::connect(addr);
    let mut writer = reader.try_clone().unwrap();
    let started = Instant::now();
    thread::scope(|scope| {
        scope.spawn(|| {
            let wrote = writer.write_all(&sent);
            println!(
                "PROBE half-close {label}: write_all={:?} at {:?}",
                wrote.map_err(|e| (e.kind(), e.raw_os_error())),
                started.elapsed()
            );
            if on_clone {
                let closed = writer.shutdown(Shutdown::Write);
                println!(
                    "PROBE half-close {label}: half-close on clone={:?} at {:?}",
                    closed.map_err(|e| (e.kind(), e.raw_os_error())),
                    started.elapsed()
                );
            }
        });
        let mut received = 0;
        let mut last = started.elapsed();
        let mut closed_original = on_clone;
        let mut buf = vec![0; 64 * 1024];
        loop {
            if !closed_original && received == len {
                // everything was echoed; close the write half through the handle that reads
                let closed = reader.shutdown(Shutdown::Write);
                println!(
                    "PROBE half-close {label}: half-close on original={:?} at {:?}",
                    closed.map_err(|e| (e.kind(), e.raw_os_error())),
                    started.elapsed()
                );
                closed_original = true;
            }
            match reader.read(&mut buf) {
                Ok(0) => {
                    println!(
                        "PROBE half-close {label}: EOF after {received} bytes at {:?}",
                        started.elapsed()
                    );
                    break;
                }
                Ok(n) => {
                    received += n;
                    last = started.elapsed();
                }
                Err(e) => {
                    println!(
                        "PROBE half-close {label}: read error {:?} at {:?}, {received} bytes, last progress at {last:?}",
                        (e.kind(), e.raw_os_error()),
                        started.elapsed()
                    );
                    break;
                }
            }
        }
    });
}

fn std_echo_server() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            thread::spawn(move || {
                let mut buf = vec![0; 4096];
                let mut total = 0;
                loop {
                    match stream.read(&mut buf) {
                        Ok(0) => break,
                        Ok(n) => {
                            stream.write_all(&buf[..n]).unwrap();
                            total += n;
                        }
                        Err(e) => {
                            println!(
                                "PROBE std echo server: read error {:?} after {total}",
                                (e.kind(), e.raw_os_error())
                            );
                            return;
                        }
                    }
                }
                println!("PROBE std echo server: EOF after {total} bytes");
            });
        }
    });
    addr
}

#[test]
fn probe_half_close() {
    let addr = std_echo_server();
    half_close_client(addr, "std server, 1 KiB, clone", true, 1024);
    half_close_client(addr, "std server, 1 MiB, clone", true, 1024 * 1024);
    half_close_client(addr, "std server, 1 MiB, original", false, 1024 * 1024);
}
