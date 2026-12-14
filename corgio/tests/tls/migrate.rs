//! Moving a stream to another thread in the middle of a connection: `into_parts` and `detach` on thread 0, the
//! `TcpStream` and the `Session` in a message, `attach_nonblocking` and `from_parts` on thread 1. The peer is a
//! blocking rustls client.

use crate::common::{
    client, engines, finish_handshake, matrix, payload, BlockingClient, Engine, Host, Job, Pki,
    Policy, Server, Versions, CANCEL, CLOSE, TIMEOUT,
};
use corgio::tls::{TlsStream, DEFAULT_BUFFER_LIMIT};
use corgio::{Builder, Context};
use socket2::SockRef;
use std::io::{ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// What `move_conn` reports: the plaintext thread 0 read while draining, whether `into_parts` returned a held
/// `Buf`, and the new connection key on thread 1 or the kind of the `from_parts` error.
struct Moved {
    drained: Vec<u8>,
    held: bool,
    id: Result<u64, ErrorKind>,
}

/// Reads until `WouldBlock`, then `resume`s, and repeats while `resume` reports `readable` (step 1 of
/// `from_parts`). The plaintext read goes to `into`.
fn drain(tls: &mut TlsStream, cx: &mut Context<'_, Job>, into: &mut Vec<u8>) {
    let mut buf = [0; 4096];
    loop {
        loop {
            match tls.read(&mut buf) {
                Ok(n) if n > 0 => into.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                other => panic!("draining: {other:?}"),
            }
        }
        if !tls.resume(cx).unwrap().readable {
            return;
        }
    }
}

/// Moves connection `id` from thread 0 to thread 1, where it runs with `policy`, following the steps of
/// `from_parts`: with `drain`, thread 0 drains the stream first; then it cancels the receive and waits until
/// nothing is in flight. No data arrives meanwhile in these tests, so step 3 never repeats. The plaintext drained
/// travels with the session and goes in front of what thread 1 reads.
fn move_conn(server: &Server, id: u64, drain: bool, policy: Policy) -> Moved {
    let drained = server.call(move |host, cx| {
        let conn = host.conn(id);
        let sock = conn.sock;
        let mut drained = Vec::new();
        if drain {
            self::drain(conn.tls(), cx, &mut drained);
        }
        cx.cancel_recv(sock, id | CANCEL);
        drained
    });
    server.wait("the cancel", move |host| {
        host.canceled.contains_key(&id) && host.conn(id).tls().in_flight() == 0
    });
    let answer = server.call(move |host, cx| {
        let tls = host.conns.remove(&id).unwrap().tls.unwrap();
        let (sock, session, held) = tls.into_parts();
        let was_held = !held.is_empty();
        for buf in held {
            cx.release(buf);
        }
        let held = was_held;
        let stream = cx.detach(sock).unwrap();
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(
            move |host: &mut Host, cx: &mut Context<'_, Job>| {
                let sock = cx.attach_nonblocking(stream).unwrap();
                let id = host.take_id();
                let id = match TlsStream::from_parts(sock, session, id) {
                    Ok(tls) => {
                        host.run(cx, id, tls, policy);
                        host.conn(id).got.splice(0..0, drained.iter().copied());
                        Ok(id)
                    }
                    Err(error) => {
                        let (error, sock) = error.into_parts();
                        cx.close(sock, id | CLOSE);
                        Err(error.kind())
                    }
                };
                let moved = Moved { drained, held, id };
                reply.send(moved).unwrap();
            },
        ));
        assert!(cx.handle().send(1, job).is_ok());
        answer
    });
    answer.recv_timeout(TIMEOUT).unwrap()
}

/// A runtime with two threads, and a client whose connection runs on thread 0 with `policy`. Returns the
/// connection key on thread 0 once the handshake finished.
pub(crate) fn connected(
    builder: Builder,
    pki: &Pki,
    engine: Engine,
    versions: Versions,
    policy: Policy,
) -> (Server, BlockingClient, u64) {
    let server = Server::with(builder.threads(2), None);
    let mut client = client(server.addr(), pki.client_config(versions));
    let sock = server.accepted();
    let accept = pki.accept(engine, versions);
    let id = server.call(move |host, cx| host.serve(cx, sock, &accept, &[], policy).unwrap());
    finish_handshake(&mut client).unwrap();
    server.wait("the handshake", move |host| host.conn(id).established);
    (server, client, id)
}

/// Sends `bytes` and reads them back from the echoing stream.
pub(crate) fn echo(client: &mut BlockingClient, bytes: &[u8]) {
    client.write_all(bytes).unwrap();
    client.flush().unwrap();
    let mut back = vec![0; bytes.len()];
    client.read_exact(&mut back).unwrap();
    assert!(back == bytes, "the echo differs");
}

/// Ends with `close_notify` and checks that the echoing stream on thread 1 ends the same way.
pub(crate) fn close(server: &Server, client: &mut BlockingClient, id: u64) {
    client.conn.send_close_notify();
    client.flush().unwrap();
    let mut rest = Vec::new();
    client.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
    server.wait_on(1, "on_done", move |host| host.conn(id).done.is_some());
    let done = server.call_on(1, move |host, _cx| {
        host.conn(id).done.take().unwrap().map_err(|e| e.kind())
    });
    assert_eq!(done, Ok(()));
}

// Defect this test catches: a stream that cannot be rebuilt from its parts, or that comes back unable to receive
// or send. Thread 0 echoes, the connection moves, and thread 1 echoes and closes.
#[test]
fn a_stream_moves_to_another_thread_mid_connection() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::ECHO);
        echo(&mut client, b"before");
        let moved = move_conn(&server, id, false, Policy::ECHO);
        let id = moved.id.unwrap();
        assert!(!moved.held);
        echo(&mut client, b"after");
        close(&server, &mut client, id);
        let got = server.call_on(1, move |host, _cx| host.conn(id).got.clone());
        assert_eq!(got, b"after", "{engine:?}");
        server.stop();
    }
}

// Defect this test catches: plaintext the session decrypted on thread 0 but the handler did not read is lost, or
// `start` does not report it, after the move.
#[test]
fn unread_plaintext_moves_with_the_session() {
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
        let id = move_conn(&server, id, false, Policy::ECHO).id.unwrap();
        let mut back = [0; 6];
        client.read_exact(&mut back).unwrap();
        assert_eq!(&back, b"abcdef", "{engine:?}");
        echo(&mut client, b"more");
        close(&server, &mut client, id);
        let got = server.call_on(1, move |host, _cx| host.conn(id).got.clone());
        assert_eq!(got, b"abcdefmore", "{engine:?}");
        server.stop();
    }
}

/// Makes thread 0's stream on connection `id` hold ciphertext. The receive is cancelled, the client sends
/// 60 records of 1000 bytes in one write, and once all of them are in the socket (`peek`), the stream is split
/// and made again on thread 0 with `from_parts`, which arms a fresh receive: the one buffer (64 KiB) it reads
/// holds all the records, more than the plaintext queue (16 KiB) takes. Returns the new key and the plaintext
/// sent.
fn hold_ciphertext(server: &Server, client: &mut BlockingClient, id: u64) -> (u64, Vec<u8>) {
    let sock = server.call(move |host, cx| {
        let sock = host.conn(id).sock;
        cx.cancel_recv(sock, id | CANCEL);
        sock
    });
    server.wait("the cancel", move |host| {
        host.canceled.contains_key(&id) && host.conn(id).tls().in_flight() == 0
    });
    let plain = payload(60 * 1000);
    let mut wire = Vec::new();
    for record in plain.chunks(1000) {
        client.conn.writer().write_all(record).unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut wire).unwrap();
        }
    }
    assert!(wire.len() < 64 * 1024);
    client.sock.write_all(&wire).unwrap();
    let want = wire.len();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let arrived = server.call(move |_host, cx| {
            let mut buf = vec![MaybeUninit::<u8>::uninit(); 64 * 1024];
            match SockRef::from(&cx.socket(sock).unwrap()).peek(&mut buf) {
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => 0,
                Err(e) => panic!("peek: {e}"),
            }
        });
        if arrived >= want {
            break;
        }
        assert!(Instant::now() < deadline, "the records never arrived");
        thread::sleep(Duration::from_millis(1));
    }
    let id = server.call(move |host, cx| {
        let (sock, session, held) = host.conns.remove(&id).unwrap().tls.unwrap().into_parts();
        assert!(held.is_empty());
        let id = host.take_id();
        let tls = TlsStream::from_parts(sock, session, id).unwrap();
        host.run(cx, id, tls, Policy::MANUAL);
        id
    });
    server.wait("the held ciphertext", move |host| {
        let tls = host.conn(id).tls();
        tls.in_flight() == 0 && tls.buffered_plaintext() >= 16 * 1024
    });
    (id, plain)
}

fn big_buffers() -> Builder {
    Builder::new().buffer_size(64 * 1024).read_size(64 * 1024)
}

// Defect this test catches: a stream that holds ciphertext (more than the plaintext queue takes, with 64 KiB
// buffers) is split with that ciphertext still held, so its bytes cannot follow the session. Thread 0 follows the
// steps of `from_parts` (drain, cancel), `into_parts` returns no held `Buf`, and every byte the client sent
// before and after the move reaches the stream on thread 1 in order, the drained part carried with the session.
#[test]
fn a_stream_holding_ciphertext_moves_after_the_drain() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(big_buffers(), &pki, engine, versions, Policy::MANUAL);
        let (id, before) = hold_ciphertext(&server, &mut client, id);
        let moved = move_conn(&server, id, true, Policy::ECHO);
        assert!(
            !moved.held,
            "{engine:?}: into_parts returned held ciphertext"
        );
        assert!(
            moved.drained == before,
            "{engine:?}: the drained plaintext differs"
        );
        let id = moved.id.unwrap();
        let after = payload(20 * 1000);
        echo(&mut client, &after);
        close(&server, &mut client, id);
        let got = server.call_on(1, move |host, _cx| host.conn(id).got.clone());
        assert!(
            got == [before, after].concat(),
            "{engine:?}: the bytes on thread 1 differ"
        );
        server.stop();
    }
}

// What `from_parts` documents for a session whose stream saw the TCP stream end: rustls accepts it and `read`
// returns `UnexpectedEof`; OpenSSL fails with `InvalidData`. The client reads once (so nothing is left unread on
// its side and its close sends a FIN, not a reset) and goes away.
#[test]
fn a_session_keeps_the_end_of_the_tcp_stream() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        server.call(move |host, cx| assert_eq!(host.conn(id).tls().write(cx, b"x").unwrap(), 1));
        let mut one = [0; 1];
        client.read_exact(&mut one).unwrap();
        drop(client);
        server.wait("the end of the TCP stream", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        let result = server.call(move |host, cx| {
            let (sock, session, held) = host.conns.remove(&id).unwrap().tls.unwrap().into_parts();
            assert!(held.is_empty());
            match TlsStream::from_parts(sock, session, id) {
                Ok(tls) => {
                    host.run(cx, id, tls, Policy::MANUAL);
                    let read = host.conn(id).tls().read(&mut [0; 16]).map_err(|e| e.kind());
                    host.close(cx, id);
                    Ok(read)
                }
                Err(error) => {
                    let (error, sock) = error.into_parts();
                    cx.close(sock, id | CLOSE);
                    Err(error.kind())
                }
            }
        });
        match engine {
            Engine::Rustls => assert_eq!(result, Ok(Err(ErrorKind::UnexpectedEof)), "{versions:?}"),
            #[cfg(feature = "openssl")]
            Engine::Openssl => assert_eq!(result, Err(ErrorKind::InvalidData), "{versions:?}"),
        }
        server.stop();
    }
}

// Defect this test catches: the stream made by `from_parts` resets the buffer limit to the default. Thread 0 sets
// a small limit; on thread 1 the peer does not read yet, so after the first buffer goes out, `write` takes about
// the limit and then says `WouldBlock`. With the default limit it would take about 64 KiB more.
#[test]
fn the_buffer_limit_holds_after_the_move() {
    const LIMIT: usize = 4096;
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        server.call(move |host, _cx| host.conn(id).tls().set_buffer_limit(LIMIT));
        let id = move_conn(&server, id, false, Policy::MANUAL).id.unwrap();
        let taken = server.call_on(1, move |host, cx| {
            let tls = host.conn(id).tls();
            let chunk = [7; 1024];
            let mut taken = 0;
            loop {
                match tls.write(cx, &chunk) {
                    Ok(n) => taken += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return taken,
                    Err(e) => panic!("write: {e}"),
                }
                assert!(taken < 4 * DEFAULT_BUFFER_LIMIT, "the stream never refused");
            }
        });
        assert!(
            taken <= chunk_and_limit(LIMIT),
            "{engine:?}: took {taken} bytes with a limit of {LIMIT}"
        );
        let mut back = vec![0; taken];
        client.read_exact(&mut back).unwrap();
        assert!(back.iter().all(|&b| b == 7));
        server.call_on(1, move |host, cx| {
            host.conn(id).tls().close_write(cx).unwrap()
        });
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        server.wait_on(1, "on_done", move |host| host.conn(id).done.is_some());
        server.stop();
    }
}

// The first write goes out in a buffer at once; the writes after it wait in the session up to the limit.
fn chunk_and_limit(limit: usize) -> usize {
    1024 + limit
}

// What `from_parts` documents for a session that failed with a TLS error: it fails again, with `InvalidData`. The
// client sends a record that does not decrypt.
#[test]
fn a_session_that_failed_does_not_start_again() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        let mut record = vec![23, 3, 3, 0, 64];
        record.extend_from_slice(&[0x5a; 64]);
        client.sock.write_all(&record).unwrap();
        server.wait("the TLS error", move |host| {
            let conn = host.conn(id);
            conn.failed.is_some() && conn.tls().in_flight() == 0
        });
        let kind = server.call(move |host, cx| {
            let (sock, session, held) = host.conns.remove(&id).unwrap().tls.unwrap().into_parts();
            assert!(held.is_empty());
            let error = TlsStream::from_parts(sock, session, id).unwrap_err();
            let (error, sock) = error.into_parts();
            cx.close(sock, id | CLOSE);
            error.kind()
        });
        assert_eq!(kind, ErrorKind::InvalidData, "{engine:?}");
        drop(client);
        server.stop();
    }
}

// What `from_parts` documents for a session on which `close_write` was called: the new stream cannot send. rustls
// takes the plaintext and its send fails; OpenSSL refuses it with `InvalidData`.
#[test]
fn a_session_after_close_write_cannot_send() {
    let pki = Pki::new();
    let versions = crate::common::versions()[0];
    for engine in engines() {
        let (server, mut client, id) =
            connected(Builder::new(), &pki, engine, versions, Policy::MANUAL);
        server.call(move |host, cx| host.conn(id).tls().close_write(cx).unwrap());
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        server.wait("on_done", move |host| host.conn(id).done.is_some());
        let id = move_conn(&server, id, false, Policy::MANUAL).id.unwrap();
        let written = server.call_on(1, move |host, cx| {
            host.conn(id).tls().write(cx, b"late").map_err(|e| e.kind())
        });
        match engine {
            Engine::Rustls => {
                assert_eq!(written, Ok(4));
                let deadline = std::time::Instant::now() + TIMEOUT;
                let failed = loop {
                    let flushed = server.call_on(1, move |host, cx| host.conn(id).tls().flush(cx));
                    match flushed {
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                        other => break other,
                    }
                    assert!(std::time::Instant::now() < deadline, "the send never ended");
                    thread::sleep(Duration::from_millis(2));
                };
                assert!(failed.is_err(), "the send after close_write succeeded");
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl => assert_eq!(written, Err(ErrorKind::InvalidData)),
        }
        drop(client);
        server.stop();
    }
}
