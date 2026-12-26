//! Moving an idle stream with `TlsStream::detach`: in one callback on thread 0, `DetachedTls` in a message,
//! `attach` and `start` on thread 1. Server-side streams have a blocking
//! rustls client as their peer, client-side streams a blocking rustls server.
//!
//! A refusal is checked inside the callback where the state it names holds: a send is in flight right after
//! `write` (its `Sent` is delivered only after the callback returns), and a receive's completion is queued but
//! not delivered inside the completion delivered just before it in the same round.

use crate::common::{
    blocking_server, echo_until_closed, engines, matrix, Engine, Host, Job, Pki, Policy, Server,
    Versions, CANCEL, NAME, PLAIN, TIMEOUT,
};
use crate::migrate::{close, connected, echo};
use corgio::tls::rustls::{self, Connection};
use corgio::tls::{DetachError, DetachedTls, Progress};
use corgio::{Builder, Context, Sock};
use socket2::SockRef;
use std::io::{self, ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::net::{Shutdown, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

static TLS13: Versions = &[&rustls::version::TLS13];

/// Where a moved stream runs on thread 1: its key there and what its `start` reported.
type Moved = mpsc::Receiver<(u64, Progress)>;

/// How `detach` refused; the stream went back to its connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refused {
    Busy,
    Ended,
}

/// The thread of a blocking echoing server; it returns the number of bytes it echoed.
type Peer = thread::JoinHandle<io::Result<usize>>;

/// Detaches the stream of connection `id` inside the current callback. On success the connection leaves `host`
/// and goes to thread 1, which attaches the stream, runs it with `policy`,
/// and sends its key and the progress `start` reported. On `Busy` or `Ended` the stream goes back to its
/// connection and this returns which.
fn detach_to_thread_1(
    host: &mut Host,
    cx: &mut Context<'_, Job>,
    id: u64,
    policy: Policy,
) -> Result<Moved, Refused> {
    let tls = host.conn(id).tls.take().expect("the stream exists");
    match tls.detach(cx) {
        Ok(stream) => {
            host.conns.remove(&id);
            let (reply, moved) = mpsc::channel();
            let job = Job(Box::new(
                move |host: &mut Host, cx: &mut Context<'_, Job>| {
                    let id = host.take_id();
                    let tls = stream.attach(cx, id).unwrap();
                    let progress = host.run(cx, id, tls, policy);
                    reply.send((id, progress)).unwrap();
                },
            ));
            assert!(cx.handle().send(1, job).is_ok());
            Ok(moved)
        }
        Err(DetachError::Busy(tls)) => {
            host.conn(id).tls = Some(*tls);
            Err(Refused::Busy)
        }
        Err(DetachError::Ended(tls)) => {
            host.conn(id).tls = Some(*tls);
            Err(Refused::Ended)
        }
        Err(error) => panic!("the socket could not be detached: {error}"),
    }
}

/// Moves the idle connection `id` from thread 0 to thread 1 with one `detach`, which must not refuse.
fn move_idle(server: &Server, id: u64, policy: Policy) -> (u64, Progress) {
    let moved = server.call(move |host, cx| {
        detach_to_thread_1(host, cx, id, policy).expect("detach refused an idle stream")
    });
    moved.recv_timeout(TIMEOUT).unwrap()
}

fn take_idle(server: &Server, id: u64) -> DetachedTls {
    server.wait("only the receive in flight", move |host| {
        host.conn(id).tls().in_flight() == 1
    });
    server.call(move |host, cx| {
        host.conns
            .remove(&id)
            .unwrap()
            .tls
            .unwrap()
            .detach(cx)
            .unwrap()
    })
}

fn attach_on_thread_1(server: &Server, detached: DetachedTls, policy: Policy) -> u64 {
    server.call_on(1, move |host, cx| {
        let id = host.take_id();
        let tls = detached.attach(cx, id).unwrap();
        host.run(cx, id, tls, policy);
        id
    })
}

// Wait for the peer's byte or FIN on the test thread, without driving the TLS engine.
fn peek_ready(detached: &DetachedTls) -> Option<u8> {
    let deadline = Instant::now() + TIMEOUT;
    let mut byte = [0];
    loop {
        match detached.peek(&mut byte) {
            Ok(0) => return None,
            Ok(1) => return Some(byte[0]),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "no TCP input or EOF");
                thread::yield_now();
            }
            other => panic!("peek: {other:?}"),
        }
    }
}

#[test]
fn peek_leaves_the_record_for_the_receiving_thread() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::ECHO);
        let detached = take_idle(&server, id);
        assert_eq!(
            detached.peek(&mut [0]).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        client.write_all(b"moving").unwrap();
        client.flush().unwrap();
        // TLS application data record, not the first byte of the plaintext.
        assert_eq!(peek_ready(&detached), Some(23));
        assert_eq!(peek_ready(&detached), Some(23));
        let id = attach_on_thread_1(&server, detached, Policy::ECHO);
        let mut reply = [0; 6];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"moving");
        close(&server, &mut client, id);
        server.stop();
    }
}

#[test]
fn peek_distinguishes_tcp_eof_from_a_queued_close_notify() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        for notify in [false, true] {
            let (server, mut client, id) =
                connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
            let detached = take_idle(&server, id);
            if notify {
                client.conn.send_close_notify();
                client.flush().unwrap();
            }
            client.sock.shutdown(Shutdown::Write).unwrap();
            if notify {
                assert!(peek_ready(&detached).is_some());
                let id = attach_on_thread_1(&server, detached, Policy::MANUAL);
                server.wait_on(1, "close_notify", move |host| {
                    host.conn(id).tls().in_flight() == 0
                });
                server.call_on(1, move |host, _| {
                    assert_eq!(host.conn(id).tls().read(&mut [0]).unwrap(), 0)
                });
            } else {
                assert_eq!(peek_ready(&detached), None);
            }
            server.stop();
        }
    }
}

/// Reads the plaintext the stream of connection `id` holds, until `WouldBlock`.
fn read_all(host: &mut Host, id: u64) -> Vec<u8> {
    let tls = host.conn(id).tls();
    let mut got = Vec::new();
    let mut buf = [0; 4096];
    loop {
        match tls.read(&mut buf) {
            Ok(n) if n > 0 => got.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == ErrorKind::WouldBlock => return got,
            other => panic!("read: {other:?}"),
        }
    }
}

/// Whether the socket `sock` of thread 0 holds no unread byte (its peek would block).
fn socket_empty(cx: &Context<'_, Job>, sock: Sock) -> bool {
    let mut buf = [MaybeUninit::<u8>::uninit(); 1];
    match SockRef::from(&cx.socket(sock).unwrap()).peek(&mut buf) {
        Err(e) if e.kind() == ErrorKind::WouldBlock => true,
        Ok(_) => false,
        Err(e) => panic!("peek: {e}"),
    }
}

/// Writes `bytes` on the client-side stream of connection `id` on `thread` and waits until the echo came back.
fn request(server: &Server, thread: usize, id: u64, bytes: &'static [u8]) {
    server.call_on(thread, move |host, cx| {
        let conn = host.conn(id);
        conn.got.clear();
        conn.out.extend_from_slice(bytes);
        conn.write_out(cx);
    });
    server.wait_on(thread, "the echo", move |host| {
        host.conn(id).got.len() >= bytes.len()
    });
    let got = server.call_on(thread, move |host, _cx| host.conn(id).got.clone());
    assert_eq!(got, bytes);
}

/// Ends the client-side stream of connection `id` on thread 1 and checks that the echoing server ends too, having
/// echoed `echoed` bytes.
fn finish(server: &Server, id: u64, peer: Peer, echoed: usize) {
    server.call_on(1, move |host, cx| {
        let conn = host.conn(id);
        conn.close_when_drained = true;
        conn.write_out(cx);
    });
    server.wait_on(1, "the server's close_notify", move |host| {
        let conn = host.conn(id);
        conn.end.is_some() && conn.done.is_some()
    });
    assert_eq!(peer.join().unwrap().unwrap(), echoed);
}

// Defect this test catches: `detach` refusing an idle server-side stream, or the stream attached on
// another thread unable to receive or send. Thread 0 echoes, the stream moves in one call, thread 1 echoes and
// closes, and the bytes on both sides are exact.
#[test]
fn an_idle_server_stream_moves_with_detach() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::ECHO);
        echo(&mut client, b"before");
        server.call(move |host, cx| assert!(host.conn(id).tls().recv_armed(cx)));
        let (id, _) = move_idle(&server, id, Policy::ECHO);
        server.call_on(1, move |host, cx| {
            assert!(host.conn(id).tls().recv_armed(cx))
        });
        echo(&mut client, b"after");
        close(&server, &mut client, id);
        let got = server.call_on(1, move |host, _cx| host.conn(id).got.clone());
        assert_eq!(got, b"after", "{engine:?} {versions:?}");
        server.stop();
    }
}

// Defect this test catches: the same for a client-side stream (`client`, `openssl_client`), which the runtime
// dialed: it must move after a request and keep exchanging with its server.
#[test]
fn an_idle_client_stream_moves_with_detach() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (addr, peer) = blocking_server(pki.server_config(versions), echo_until_closed);
        let server = Server::with(Builder::new().threads(2), None);
        let config = pki.connect(engine, versions);
        let id = server.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
        request(&server, 0, id, b"ping");
        let (id, _) = move_idle(&server, id, Policy::COLLECT);
        request(&server, 1, id, b"pong");
        finish(&server, id, peer, 8);
        server.stop();
    }
}

/// A blocking rustls server for TLS 1.3 that finishes the handshake, sends its NewSessionTicket messages and
/// says so on `ready`, then, if `update`, waits for `go`, sends a KeyUpdate that asks for the client's, and says
/// so again. Then it echoes until the client ends.
fn quiet_server(
    pki: &Pki,
    update: bool,
) -> (SocketAddr, Peer, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (ready, readied) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let (addr, peer) = blocking_server(pki.server_config(TLS13), move |server| {
        while server.conn.is_handshaking() {
            server.conn.complete_io(&mut server.sock)?;
        }
        while server.conn.wants_write() {
            server.conn.write_tls(&mut server.sock)?;
        }
        ready.send(()).unwrap();
        if update {
            gone.recv().unwrap();
            server
                .conn
                .refresh_traffic_keys()
                .map_err(io::Error::other)?;
            while server.conn.wants_write() {
                server.conn.write_tls(&mut server.sock)?;
            }
            ready.send(()).unwrap();
        }
        echo_until_closed(server)
    });
    (addr, peer, readied, go)
}

/// Dials the quiet server with `engine`, waits until it said `ready`, and then until the client-side stream has
/// received and been passed both tickets the server sends by default, counted by the session (rustls) or by the
/// client context's new-session callback (OpenSSL), and nothing is in flight but the receive. The server sends
/// nothing else, so the stream is idle then.
fn dial_until_tickets(
    server: &Server,
    pki: &Pki,
    engine: Engine,
    addr: SocketAddr,
    readied: &mpsc::Receiver<()>,
) -> u64 {
    let counted = Arc::new(AtomicUsize::new(0));
    let config = pki.connect_counting_tickets(engine, TLS13, &counted);
    let id = server.call(move |host, cx| host.dial(cx, addr, config, NAME, Policy::COLLECT));
    readied.recv_timeout(TIMEOUT).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let counted = Arc::clone(&counted);
        let idle = server.call(move |host, _cx| {
            let conn = host.conn(id);
            let Some(tls) = conn.tls.as_ref() else {
                return false;
            };
            let tickets = match tls.connection().rustls() {
                Some(Connection::Client(client)) => client.tls13_tickets_received() as usize,
                Some(Connection::Server(_)) => unreachable!("the stream is the client side"),
                None => counted.load(Relaxed),
            };
            conn.established && tickets == 2 && tls.in_flight() == 1
        });
        if idle {
            return id;
        }
        assert!(
            Instant::now() < deadline,
            "{engine:?}: the tickets never came"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn peek_does_not_consume_a_key_update_in_transit() {
    let pki = Pki::new();
    for engine in engines() {
        let (addr, peer, readied, go) = quiet_server(&pki, true);
        let server = Server::with(Builder::new().threads(2), None);
        let id = dial_until_tickets(&server, &pki, engine, addr, &readied);
        let detached = take_idle(&server, id);
        go.send(()).unwrap();
        readied.recv_timeout(TIMEOUT).unwrap();
        assert!(peek_ready(&detached).is_some());
        let id = attach_on_thread_1(&server, detached, Policy::COLLECT);
        request(&server, 1, id, b"still usable");
        finish(&server, id, peer, b"still usable".len());
        server.stop();
    }
}

// Defect this test catches: a TLS 1.3 client-side stream refusing `detach` (or losing bytes after it) once the
// NewSessionTicket records its server sent after the handshake were received and passed on: no application data
// came, but the stream is idle. The server sent its tickets before saying `ready`.
#[test]
fn a_client_stream_moves_after_the_tickets() {
    let pki = Pki::new();
    for engine in engines() {
        let (addr, peer, readied, _go) = quiet_server(&pki, false);
        let server = Server::with(Builder::new().threads(2), None);
        let id = dial_until_tickets(&server, &pki, engine, addr, &readied);
        let moved = server.call(move |host, cx| {
            detach_to_thread_1(host, cx, id, Policy::COLLECT).expect("detach refused")
        });
        let (id, _) = moved.recv_timeout(TIMEOUT).unwrap();
        request(&server, 1, id, b"after the tickets");
        finish(&server, id, peer, 17);
        server.stop();
    }
}

// Defect this test catches: a stream that got a KeyUpdate asking for its own being moved while its reply is
// being sent, or refused although nothing is in flight. `detach` is called inside the callback of the receive
// that brought the KeyUpdate, right after `on_recv`: it must refuse exactly when a send is in flight then
// (`in_flight` 2: the next receive and the send), and succeed after the `Sent`. Either way the moved stream
// then exchanges data, which needs the client's KeyUpdate to have reached the server before it.
#[test]
fn a_client_stream_moves_after_a_key_update() {
    let pki = Pki::new();
    for engine in engines() {
        let (addr, peer, readied, go) = quiet_server(&pki, true);
        let server = Server::with(Builder::new().threads(2), None);
        let id = dial_until_tickets(&server, &pki, engine, addr, &readied);
        let (report, reported) = mpsc::channel();
        server.call(move |host, _cx| {
            host.react = Some(Box::new(move |host, cx, token| {
                if token != id {
                    return true;
                }
                let in_flight = host.conn(id).tls().in_flight();
                let moved = detach_to_thread_1(host, cx, id, Policy::COLLECT);
                report.send((in_flight, moved)).unwrap();
                false
            }));
        });
        go.send(()).unwrap();
        readied.recv_timeout(TIMEOUT).unwrap();
        let (in_flight, moved) = reported.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(
            moved.as_ref().err().copied(),
            (in_flight == 2).then_some(Refused::Busy),
            "{engine:?}: in flight {in_flight}"
        );
        let moved = match moved {
            Ok(moved) => moved,
            Err(_) => {
                server.wait("the Sent", move |host| host.conn(id).tls().in_flight() == 1);
                server.call(move |host, cx| {
                    detach_to_thread_1(host, cx, id, Policy::COLLECT).expect("detach refused")
                })
            }
        };
        let (id, _) = moved.recv_timeout(TIMEOUT).unwrap();
        request(&server, 1, id, b"after the update");
        finish(&server, id, peer, 16);
        server.stop();
    }
}

// Defect this test catches: `detach` taking a stream whose send is in flight. Right after `write`, in the same
// callback, it must refuse and give the stream back; the stream then delivers what it wrote, and once the `Sent`
// was passed on, it moves and echoes on thread 1.
#[test]
fn a_stream_with_a_send_in_flight_is_not_detached() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        let refused = server.call(move |host, cx| {
            assert_eq!(host.conn(id).tls().write(cx, b"hello").unwrap(), 5);
            let refused = detach_to_thread_1(host, cx, id, Policy::ECHO).err();
            (refused, host.conn(id).tls().in_flight())
        });
        assert_eq!(refused, (Some(Refused::Busy), 2), "{engine:?} {versions:?}");
        let mut back = [0; 5];
        client.read_exact(&mut back).unwrap();
        assert_eq!(&back, b"hello");
        server.wait("the Sent", move |host| host.conn(id).tls().in_flight() == 1);
        let (id, _) = move_idle(&server, id, Policy::ECHO);
        echo(&mut client, b"after");
        close(&server, &mut client, id);
        server.stop();
    }
}

// Defect this test catches: `detach` disarming a receive whose data the runtime already read and queued, so the
// bytes would arrive for a dead socket, or leaving the stream without its receive after refusing.
// A peek sees the ciphertext before the runtime necessarily sees readability. While TLS holds the first
// plaintext and has no receive armed, let a raw receive reach the buffer wait queue without reading any bytes.
// Canceling it leaves the socket readable and queues Done. Returning the buffers and resuming TLS in the same
// callback puts the TLS Recv behind Done. Inside Done, `detach` must refuse; after `on_recv` it must succeed.
#[test]
fn a_stream_whose_receive_completion_is_queued_is_not_detached() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let builder = Builder::new().buffer_memory(64 * 16 * 1024);
        let (server, mut client, id) = connected(builder, &pki, engine, versions, Policy::MANUAL);
        client.write_all(b"first").unwrap();
        client.flush().unwrap();
        server.wait("the first plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == 5 && tls.in_flight() == 0
        });
        server.call(move |host, cx| {
            while let Some(buf) = cx.alloc() {
                host.held.push(buf);
            }
            cx.recv(host.conn(id).sock, PLAIN);
        });
        client.write_all(b"second").unwrap();
        client.flush().unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while server.call(move |host, cx| {
            cx.buffer_stats().waiting == 0 || socket_empty(cx, host.conn(id).sock)
        }) {
            assert!(
                Instant::now() < deadline,
                "the raw receive never waited with data ready"
            );
        }
        let (report, reported) = mpsc::channel();
        let first = server.call(move |host, cx| {
            let first = read_all(host, id);
            host.react = Some(Box::new(move |host, cx, token| {
                if token != id | CANCEL {
                    return true;
                }
                host.canceled.remove(&id).unwrap().unwrap();
                assert_eq!(cx.buffer_stats().held, 1, "the TLS Recv was not queued");
                assert!(!host.conn(id).tls().recv_armed(cx));
                report
                    .send(detach_to_thread_1(host, cx, id, Policy::ECHO).err())
                    .unwrap();
                false
            }));
            let sock = host.conn(id).sock;
            cx.cancel_recv(sock, id | CANCEL);
            for buf in host.held.drain(..) {
                cx.release(buf);
            }
            assert!(!host.conn(id).tls().resume(cx).unwrap().readable);
            first
        });
        assert_eq!(first, b"first");
        assert_eq!(
            reported.recv_timeout(TIMEOUT).unwrap(),
            Some(Refused::Busy),
            "{engine:?} {versions:?}: detach did not refuse as busy"
        );
        server.wait("the second plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == 6 && tls.in_flight() == 0
        });
        let moved = server.call(move |host, cx| {
            assert_eq!(read_all(host, id), b"second");
            assert!(!host.conn(id).tls().resume(cx).unwrap().readable);
            assert_eq!(host.conn(id).tls().in_flight(), 1);
            assert!(host.conn(id).tls().recv_armed(cx));
            detach_to_thread_1(host, cx, id, Policy::ECHO).expect("the second detach refused")
        });
        let (id, _) = moved.recv_timeout(TIMEOUT).unwrap();
        echo(&mut client, b"after");
        close(&server, &mut client, id);
        let got = server.call_on(1, move |host, _cx| host.conn(id).got.clone());
        assert_eq!(got, b"after", "{engine:?} {versions:?}");
        server.stop();
    }
}

#[test]
fn recv_armed_preserves_a_buffer_wait_and_ends_before_close_delivery() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let builder = Builder::new().buffer_memory(64 * 16 * 1024);
        let (server, mut client, id) = connected(builder, &pki, engine, versions, Policy::MANUAL);
        server.wait("idle receive", move |host| {
            host.conn(id).tls().in_flight() == 1
        });
        server.call(move |host, cx| {
            while let Some(buf) = cx.alloc() {
                host.held.push(buf);
            }
        });
        client.write_all(b"waiting").unwrap();
        client.flush().unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while !server.call(move |host, cx| {
            let tls = host.conn(id).tls();
            let Some(since) = cx.recv_waiting_since(tls.sock()).unwrap() else {
                return false;
            };
            assert!(tls.recv_armed(cx));
            assert_eq!(cx.recv_waiting_since(tls.sock()).unwrap(), Some(since));
            for buf in host.held.drain(..) {
                cx.release(buf);
            }
            true
        }) {
            assert!(
                Instant::now() < deadline,
                "receive never waited for a buffer"
            );
            thread::yield_now();
        }
        server.wait("plaintext", move |host| {
            host.conn(id).tls().buffered_plaintext() == 7
        });
        server.call(move |host, cx| {
            assert!(!host.conn(id).tls().recv_armed(cx));
            assert_eq!(read_all(host, id), b"waiting");
            host.conn(id).tls().resume(cx).unwrap();
            assert!(host.conn(id).tls().recv_armed(cx));
            host.close(cx, id);
            let tls = host.conn(id).tls();
            assert_eq!(tls.in_flight(), 1);
            assert!(!tls.recv_armed(cx));
        });
        server.wait("close and canceled receive", move |host| {
            host.closed.contains_key(&id) && host.conn(id).tls().in_flight() == 0
        });
        server.stop();
    }
}

#[test]
fn an_attached_stream_does_not_reopen_a_closed_write_side() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        server.call(move |host, cx| host.conn(id).tls().close_write(cx).unwrap());
        assert_eq!(client.read(&mut [0]).unwrap(), 0);
        server.wait("write shutdown", move |host| host.conn(id).done.is_some());
        let (id, _) = move_idle(&server, id, Policy::MANUAL);
        server.call_on(1, move |host, cx| {
            let tls = host.conn(id).tls();
            assert_eq!(
                tls.write(cx, b"x").unwrap_err().kind(),
                ErrorKind::BrokenPipe
            );
            assert_eq!(tls.in_flight(), 1);
        });
        drop(client);
        server.stop();
    }
}

// Defect this test catches: plaintext the session decrypted but the handler did not read making `detach` refuse,
// or being lost: the stream made on thread 1 must report it as readable from `start`, and `read` must yield it.
#[test]
fn unread_plaintext_moves_with_detach() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        client.write_all(b"abcdef").unwrap();
        client.flush().unwrap();
        server.wait("the plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == 6 && tls.in_flight() == 0
        });
        let (id, progress) = move_idle(&server, id, Policy::MANUAL);
        assert!(progress.readable, "{engine:?} {versions:?}");
        let got = server.call_on(1, move |host, _cx| read_all(host, id));
        assert_eq!(got, b"abcdef", "{engine:?} {versions:?}");
        drop(client);
        server.stop();
    }
}

/// Calls `detach` on connection `id`, which must refuse with `Ended`, and then `read` once on the stream it gave
/// back.
fn refused_then_read(server: &Server, id: u64) -> Result<usize, ErrorKind> {
    server.call(move |host, cx| {
        let moved = detach_to_thread_1(host, cx, id, Policy::MANUAL);
        assert_eq!(
            moved.err(),
            Some(Refused::Ended),
            "detach on a stream whose connection is over"
        );
        host.conn(id).tls().read(&mut [0; 16]).map_err(|e| e.kind())
    })
}

// Defect this test catches: `detach` taking a stream that saw the TCP stream end without `close_notify`, so the
// end is lost with the stream's state and a dead connection moves. The receive saw EOF (`in_flight` 0: no
// receive is armed after it); `detach` must refuse, and `read` on the stream it gave back reports
// `UnexpectedEof` as `ending.rs` expects.
#[test]
fn a_stream_whose_tcp_stream_ended_is_not_detached() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        client.sock.shutdown(Shutdown::Write).unwrap();
        server.wait("the end of the TCP stream", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        server.call(move |host, cx| assert!(!host.conn(id).tls().recv_armed(cx)));
        let read = refused_then_read(&server, id);
        assert_eq!(
            read,
            Err(ErrorKind::UnexpectedEof),
            "{engine:?} {versions:?}"
        );
        drop(client);
        server.stop();
    }
}

// Defect this test catches: `detach` taking a stream whose receive ended with an error, which the stream holds to
// report late outside the session, so the error would be dropped. The peer resets the connection; once the
// receive ended (`in_flight` 0), `detach` must refuse and `read` must return the reset.
#[test]
fn a_stream_whose_receive_failed_is_not_detached() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        server.wait("the receive error", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        server.call(move |host, cx| assert!(!host.conn(id).tls().recv_armed(cx)));
        let read = refused_then_read(&server, id);
        assert_eq!(
            read,
            Err(ErrorKind::ConnectionReset),
            "{engine:?} {versions:?}"
        );
        server.stop();
    }
}

// Defect this test catches: `detach` taking a stream whose send failed, which the stream holds to report late
// outside the session. The stream holds unread plaintext, so no receive is armed and only the send can see the
// peer's reset. The test waits until the reset is in the runtime's socket (a `peek` there fails), then writes:
// the send on a reset connection fails. `detach` must refuse; `read` still yields the plaintext, and `write`
// reports the failure.
#[test]
fn a_stream_whose_send_failed_is_not_detached() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        client.write_all(b"abc").unwrap();
        client.flush().unwrap();
        server.wait("the plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == 3 && tls.in_flight() == 0
        });
        SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let peeked = server.call(move |host, cx| {
                let mut buf = [MaybeUninit::<u8>::uninit(); 1];
                let sock = cx.socket(host.conn(id).sock).unwrap();
                SockRef::from(&sock).peek(&mut buf).map_err(|e| e.kind())
            });
            match peeked {
                Err(ErrorKind::WouldBlock) => {}
                Err(_) => break,
                Ok(n) => panic!("{engine:?} {versions:?}: peeked {n} bytes instead of the reset"),
            }
            assert!(Instant::now() < deadline, "the reset never arrived");
            thread::sleep(Duration::from_millis(1));
        }
        let taken = server.call(move |host, cx| host.conn(id).tls().write(cx, b"reply").unwrap());
        assert_eq!(taken, 5);
        server.wait("the failed send", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        let (plain, write) = server.call(move |host, cx| {
            let moved = detach_to_thread_1(host, cx, id, Policy::MANUAL);
            assert_eq!(
                moved.err(),
                Some(Refused::Ended),
                "detach on a stream whose send failed"
            );
            let plain = read_all(host, id);
            let write = host.conn(id).tls().write(cx, b"more").map_err(|e| e.kind());
            (plain, write)
        });
        assert_eq!(plain, b"abc", "{engine:?} {versions:?}");
        let error = write.expect_err("the write after a failed send");
        assert_ne!(error, ErrorKind::WouldBlock, "{engine:?} {versions:?}");
        server.stop();
    }
}

// What `detach` does with a stream that got the peer's `close_notify` while the TCP stream has not ended: the
// session wants no more and no receive is armed, so it detaches; the new stream's `start` reports `readable`
// and its `read` returns the clean end, `Ok(0)`.
#[test]
fn a_stream_after_close_notify_without_the_tcp_end_moves() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        client.conn.send_close_notify();
        client.flush().unwrap();
        server.wait("the close_notify", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        let (id, progress) = move_idle(&server, id, Policy::MANUAL);
        assert!(progress.readable, "{engine:?} {versions:?}");
        let read = server.call_on(1, move |host, _cx| {
            host.conn(id).tls().read(&mut [0; 16]).map_err(|e| e.kind())
        });
        assert_eq!(read, Ok(0), "{engine:?} {versions:?}");
        drop(client);
        server.stop();
    }
}
