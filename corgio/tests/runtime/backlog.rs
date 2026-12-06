//! The listen backlog ([`Builder::listen_backlog`]): the setting reaches `listen`, and without it the backlog is
//! the kernel's limit.
//!
//! A job holds the only runtime thread so that it accepts nothing, clients start connecting without waiting, and
//! the test counts the clients whose handshake finished. The kernel finishes handshakes only while the listening
//! socket's queue has room, so the count follows the backlog: Linux admits one more than the backlog, and macOS
//! and the BSDs up to one and a half times the backlog.

#![cfg(unix)]

use crate::common::{Server, TIMEOUT};
use corgio::Builder;
use socket2::{Domain, Protocol, Socket, Type};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

// How long the count of finished handshakes may take to settle. A client whose handshake the kernel did not
// finish sends its SYN again only after a second, so the count does not move between this and then.
const SETTLE: Duration = Duration::from_millis(500);

// Starts connecting and does not wait for the handshake.
fn dial(addr: SocketAddr) -> Socket {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP)).unwrap();
    socket.set_nonblocking(true).unwrap();
    match socket.connect(&addr.into()) {
        Ok(()) => {}
        Err(error) if error.raw_os_error() == Some(libc::EINPROGRESS) => {}
        Err(error) => panic!("connect: {error}"),
    }
    socket
}

// Starts a one-thread runtime from `builder`, holds its thread, dials `clients` connections, and returns how many
// of them finished their handshake: all of them as soon as they have, otherwise the count after `SETTLE`.
fn admitted(builder: Builder, clients: usize) -> usize {
    let server = Server::with(builder.threads(1).listen("127.0.0.1:0".parse().unwrap()));
    let (release, held) = mpsc::channel::<()>();
    let (entered, holding) = mpsc::channel();
    server.post(0, move |_t, _cx| {
        entered.send(()).unwrap();
        // Ends when the test releases the thread, or when the test failed and dropped the sender.
        let _ = held.recv_timeout(TIMEOUT);
    });
    holding.recv_timeout(TIMEOUT).unwrap();

    let sockets: Vec<Socket> = (0..clients).map(|_| dial(server.addr())).collect();
    let finished = || {
        sockets
            .iter()
            .filter(|socket| socket.peer_addr().is_ok())
            .count()
    };
    let deadline = Instant::now() + SETTLE;
    while finished() < clients && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let admitted = finished();

    drop(sockets);
    release.send(()).unwrap();
    server.runtime.stop();
    server.runtime.join().unwrap();
    admitted
}

/// Defect caught: `listen_backlog` does not reach `listen`, so a short backlog admits as many connections as the
/// default.
#[test]
fn a_short_backlog_admits_few_connections() {
    const CLIENTS: usize = 100;
    let short = admitted(Builder::new().listen_backlog(8), CLIENTS);
    assert!(
        (1..=CLIENTS / 2).contains(&short),
        "a backlog of 8 admitted {short} of {CLIENTS} connections"
    );
    // The default admits them all: the kernel's limit is at least 128 on the OSes the tests run on.
    assert_eq!(admitted(Builder::new(), CLIENTS), CLIENTS);
}

/// Defect caught: without `listen_backlog` the backlog is a fixed 128 (what mio's `TcpListener::bind` and the
/// standard library use) instead of the kernel's limit. Only Linux has a default limit above 128 to tell the two
/// apart (`net.core.somaxconn` is 4096 since Linux 5.4).
#[cfg(target_os = "linux")]
#[test]
fn the_default_backlog_is_the_kernel_limit() {
    const CLIENTS: usize = 300;
    let limit: usize = std::fs::read_to_string("/proc/sys/net/core/somaxconn")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if limit < CLIENTS {
        eprintln!("skipped: net.core.somaxconn is {limit}, below the {CLIENTS} connections this test needs");
        return;
    }
    assert_eq!(admitted(Builder::new(), CLIENTS), CLIENTS);
}
