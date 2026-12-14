//! Connections the peer reset before they were accepted. On macOS such a connection used to reach the handler as
//! `accept_error`: `TCP_NODELAY` fails on it with `EINVAL` (IPv4), and `accept` returns no peer address for it,
//! which paused accepting on the listening socket for 0.5 seconds each (IPv6). Linux accepts such a connection
//! and its first receive fails; Windows reports it from `accept`, which was skipped already.

use crate::common::{connect, Seen, Server, TIMEOUT};
use corgio::Builder;
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::sync::mpsc;
use std::time::Duration;

// The clients that reset before they are accepted.
const RESETS: usize = 4;

// Holds the runtime's one thread, lets `RESETS` clients connect and reset and one live client connect and write,
// lets the thread go, and checks that the handler sees no accept error and gets the live client's bytes. The
// resets reach the server while the thread is held, so every one of them is in the accept queue, ahead of the live
// connection, when accepting starts.
fn resets_before_accept(addr: SocketAddr) {
    let server = Server::with(Builder::new().threads(1).listen(addr));
    let (started, holding) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    server.post(0, move |_, _| {
        started.send(()).unwrap();
        let _ = held.recv_timeout(TIMEOUT);
    });
    holding.recv_timeout(TIMEOUT).unwrap();

    for _ in 0..RESETS {
        let client = connect(server.addr());
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
    }
    let mut live = connect(server.addr());
    live.write_all(b"live").unwrap();
    release.send(()).unwrap();

    // Every accepted connection gets a receive. The dead ones Linux delivers end with an error or the end of the
    // stream; the live one, behind them in the accept queue, delivers its bytes.
    let mut accepted = 0;
    loop {
        match server.next() {
            Seen::Accepted(sock) => {
                accepted += 1;
                server.call(0, move |_, cx| cx.recv_vectored(sock, 1));
            }
            Seen::Recv(1, Ok(Some(bytes)), _) => {
                assert_eq!(bytes, b"live");
                break;
            }
            Seen::Recv(1, _, _) => {}
            Seen::AcceptError(error) => panic!(
                "a connection reset before it was accepted came as an accept error: {error:?} (os {:?})",
                error.raw_os_error()
            ),
            other => panic!("unexpected: {other:?}"),
        }
    }
    // macOS drops a connection reset before it was accepted; Linux hands it over.
    if cfg!(target_os = "macos") {
        assert_eq!(accepted, 1, "a reset connection was given to the handler");
    }
    drop(live);
    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Catches a `TCP_NODELAY` failure on a connection the peer reset before it was accepted (`EINVAL` on macOS)
/// reported to the handler as an accept error.
#[test]
fn a_connection_reset_before_it_is_accepted_is_not_an_accept_error() {
    resets_before_accept("127.0.0.1:0".parse().unwrap());
}

/// Catches an accept that returns no peer address (macOS, IPv6, a connection reset before it was accepted) taken
/// for a failure of the listening socket: an accept error, and accepting paused for 0.5 seconds for each.
#[test]
fn an_ipv6_connection_reset_before_it_is_accepted_is_not_an_accept_error() {
    let addr: SocketAddr = "[::1]:0".parse().unwrap();
    // A machine without IPv6 loopback (some containers) cannot run this.
    if TcpListener::bind(addr).is_err() {
        eprintln!("skipped: no IPv6 loopback");
        return;
    }
    resets_before_accept(addr);
}
