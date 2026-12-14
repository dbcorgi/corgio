//! One read of the stream's receive that fills several buffers: the order of the ciphertext, what the stream
//! holds, detaching in the middle of a read, and a read during which receiving ends.
//!
//! Every test puts the bytes of two reads in the runtime's socket before the runtime reads any of them
//! ([`stage`]). The first read after the handshake takes one buffer (a read takes several only after a read that
//! filled its buffers) and the second takes the rest: two buffers and a half. The records ([`records`]) are laid
//! out so that the first buffer of the second read alone gives the session more plaintext than its queue takes
//! (16 KiB): either engine then takes nothing of the second buffer, and the stream holds it whole with the third
//! behind it, until the handler reads.

use crate::common::*;
use corgio::tls::rustls::ClientConnection;
use corgio::tls::DetachError;
use corgio::Builder;
use socket2::SockRef;
use std::io::{ErrorKind, Write};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

/// The size of one runtime buffer.
const BUFFER: usize = 16 * 1024;
/// The most one read takes: four buffers.
const READ: usize = 4 * BUFFER;
/// The plaintext of one record; the fourth record has twice as much.
const RECORD: usize = 4000;
/// The most a test stages. A Linux loopback socket with default settings takes 65495 bytes unread.
const MOST: usize = 60 * 1000;

fn start(accept: Accept) -> Server {
    let builder = Builder::new()
        .threads(1)
        .buffer_size(BUFFER)
        .read_size(READ);
    Server::with(builder, Some((accept, Policy::MANUAL)))
}

/// The ciphertext of `plain`, added to `wire`: records of [`RECORD`] bytes of plaintext, the fourth of twice that.
/// The first read (one buffer) brings three records and about half of the fourth. The first buffer of the second
/// read completes the fourth and brings three more: 20000 bytes of plaintext from one buffer.
fn records(conn: &mut ClientConnection, plain: &[u8], wire: &mut Vec<u8>) {
    let mut rest = plain;
    for at in 0.. {
        if rest.is_empty() {
            break;
        }
        let size = if at == 3 { 2 * RECORD } else { RECORD };
        let (record, after) = rest.split_at(size.min(rest.len()));
        conn.writer().write_all(record).unwrap();
        while conn.wants_write() {
            conn.write_tls(wire).unwrap();
        }
        rest = after;
    }
}

/// Puts `wire` whole in the socket of connection `id` before the runtime reads any of it: the runtime thread
/// waits in a job until the socket holds all of it. The stream's receive is armed since the handshake, so the
/// runtime then reads one buffer; the stream has plaintext after it and arms nothing more by itself. Returns once
/// that first read was passed to the stream.
fn stage(server: &Server, id: u64, client: &BlockingClient, wire: &[u8]) {
    assert!(
        wire.len() > 3 * BUFFER && wire.len() <= MOST,
        "{} bytes do not make the two reads",
        wire.len()
    );
    server.wait("the handshake", move |host| host.conn(id).established);
    let len = wire.len();
    let mut sock = &client.sock;
    let (go, started) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(move || {
            started.recv_timeout(TIMEOUT).unwrap();
            sock.write_all(wire).unwrap();
        });
        server.call(move |host, cx| {
            let sock = host.conn(id).sock;
            go.send(()).unwrap();
            let mut seen = vec![MaybeUninit::<u8>::uninit(); len + 1];
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let queued = match SockRef::from(&cx.socket(sock).unwrap()).peek(&mut seen) {
                    Ok(queued) => queued,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => 0,
                    Err(e) => panic!("peek: {e}"),
                };
                if queued == len {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the socket took {queued} of {len} bytes unread"
                );
                thread::sleep(Duration::from_millis(1));
            }
        });
    });
    settled(server, id);
    let held = server.call(move |host, cx| {
        let conn = host.conn(id);
        assert!(conn.failed.is_none(), "{:?}", conn.failed);
        cx.buffer_stats().held
    });
    assert_eq!(held, 0, "the first read was fed in whole");
}

/// Waits until nothing of the stream is in flight: every buffer of its read was passed to it, and it armed no
/// other receive (it has plaintext or holds ciphertext, or receiving ended).
fn settled(server: &Server, id: u64) {
    server.wait("the read to be passed on", move |host| {
        host.conn(id).tls().in_flight() == 0
    });
}

/// Reads the plaintext the stream has, and calls `resume` each time `read` would block: with nothing held, that
/// arms the next receive.
fn drain(server: &Server, id: u64) {
    server.call(move |host, cx| host.conn(id).pump(cx));
}

/// The buffers receives handed over and nobody returned yet. With nothing of the stream in flight and no buffer
/// in the test's hands, it is the number of buffers the stream holds.
fn holding(server: &Server) -> usize {
    server.call(|_host, cx| cx.buffer_stats().held)
}

// Defects caught: a buffer of a read fed to the session ahead of ciphertext the stream holds (the session then
// sees the bytes out of order, which ends the stream with a TLS error); a stream that holds more than one read's
// worth of buffers; a read of the stream that takes one buffer after a read that filled its buffer. The second
// read brings three buffers at once. The plaintext queue (16 KiB) is full after the first, so the stream holds the
// second. Then the handler reads some plaintext without calling `resume`: the session has room again when the
// third buffer comes, and that buffer must still wait behind the second.
#[test]
fn the_buffers_of_one_read_reach_the_session_in_order() {
    let pki = Pki::new();
    let data = numbered(14 * RECORD);
    for (engine, versions) in matrix() {
        let server = start(pki.accept(engine, versions));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        let mut wire = Vec::new();
        records(&mut client.conn, &data, &mut wire);
        stage(&server, id, &client, &wire);
        server.call(move |host, cx| {
            let mut passed = 0;
            host.react = Some(Box::new(move |host, _cx, token| {
                passed += usize::from(token == id);
                if passed < 2 {
                    return true;
                }
                // The second buffer of the read was just passed on.
                let conn = host.conn(id);
                let mut some = [0; 2 * RECORD];
                let mut read = 0;
                while read < some.len() {
                    read += conn.tls().read(&mut some[read..]).unwrap();
                }
                conn.got.extend_from_slice(&some);
                false
            }));
            // Arms the second read.
            host.conn(id).pump(cx);
        });
        settled(&server, id);
        let holds = holding(&server);
        assert_eq!(holds, 2, "{engine:?}");
        // A slow reader: every `resume` feeds in a little of what is held.
        let (got, ended, left) = server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.policy.chunk = 700;
            conn.pump(cx);
            let ended = conn.end.is_some() || conn.failed.is_some();
            (conn.got.clone(), ended, cx.buffer_stats().held)
        });
        assert!(!ended, "the connection ended ({engine:?})");
        assert!(got == data, "the plaintext differs ({engine:?})");
        assert_eq!(left, 0, "buffers stayed with the stream ({engine:?})");
        drop(client);
        server.stop();
    }
}

// Defect caught: `into_parts` gives back only some of the buffers the stream holds, so the others are lost to the
// thread's pool. The stream is closed while it holds two buffers.
#[test]
fn into_parts_gives_back_every_held_buffer() {
    let pki = Pki::new();
    let data = numbered(14 * RECORD);
    for (engine, versions) in matrix() {
        let server = start(pki.accept(engine, versions));
        let free = server.call(|_host, cx| cx.free_buffers());
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        let mut wire = Vec::new();
        records(&mut client.conn, &data, &mut wire);
        stage(&server, id, &client, &wire);
        drain(&server, id);
        settled(&server, id);
        let holds = holding(&server);
        assert_eq!(holds, 2, "{engine:?}");
        server.call(move |host, cx| host.close(cx, id));
        server.wait("the close", move |host| host.closed.contains_key(&id));
        let (returned, left, now_free) = server.call(move |host, cx| {
            let tls = host.conn(id).tls.take().unwrap();
            assert_eq!(tls.in_flight(), 0);
            let (_sock, _session, held) = tls.into_parts();
            let returned = held.len();
            for buf in held {
                cx.release(buf);
            }
            (returned, cx.buffer_stats().held, cx.free_buffers())
        });
        assert_eq!(returned, holds, "{engine:?}");
        assert_eq!(left, 0, "{engine:?}");
        assert_eq!(now_free, free, "{engine:?}");
        drop(client);
        server.stop();
    }
}

// Defect caught: a stream that counts its receive as over after the first buffer of a read, so `detach` takes the
// socket out while other buffers of that read wait for delivery: their bytes would arrive for a dead number and
// be lost to the stream. After each completion the handler reads everything and calls `resume`, so the stream
// itself holds nothing, and while buffers of the read are still to come, `detach` must refuse with `Busy`. Once
// the whole read was passed on, it succeeds and no byte is missing.
#[test]
fn detach_refuses_while_buffers_of_a_read_are_still_to_come() {
    let pki = Pki::new();
    let data = numbered(14 * RECORD);
    for (engine, versions) in matrix() {
        let server = start(pki.accept(engine, versions));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        let mut wire = Vec::new();
        records(&mut client.conn, &data, &mut wire);
        stage(&server, id, &client, &wire);
        let refused = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&refused);
        server.call(move |host, cx| {
            host.react = Some(Box::new(move |host, cx, token| {
                if token != id {
                    return true;
                }
                host.conn(id).pump(cx);
                if cx.buffer_stats().held == 0 {
                    return true;
                }
                match host.conn(id).tls.take().unwrap().detach(cx) {
                    Err(DetachError::Busy(tls)) => host.conn(id).tls = Some(*tls),
                    Ok(_) => panic!("detached while buffers of the read were still to come"),
                    Err(other) => panic!("detach: {other:?}"),
                }
                count.fetch_add(1, Relaxed);
                true
            }));
            // Arms the second read.
            host.conn(id).pump(cx);
        });
        let len = data.len();
        server.wait("the plaintext", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= len || conn.end.is_some() || conn.failed.is_some()
        });
        assert_eq!(refused.load(Relaxed), 2, "{engine:?}");
        let (got, unread) = server.call(move |host, cx| {
            host.react = None;
            let mut conn = host.conns.remove(&id).unwrap();
            assert!(conn.failed.is_none(), "{:?}", conn.failed);
            let (_stream, session) = match conn.tls.take().unwrap().detach(cx) {
                Ok(parts) => parts,
                Err(error) => panic!("detach after the read: {error:?}"),
            };
            (conn.got, unread_plaintext(session))
        });
        assert!(unread.is_empty(), "{engine:?}");
        assert!(got == data, "the plaintext differs ({engine:?})");
        drop(client);
        server.stop();
    }
}

// Defects caught: a buffer that comes after a TLS error in the same read is fed to the failed session (`on_recv`
// reports the error again, or whatever the engine makes of it) or is not returned. The second read brings three
// buffers: the first holds the end of the last record and then bytes that are not TLS, the other two only such
// bytes.
#[test]
fn the_buffers_after_a_tls_error_in_the_same_read_are_returned() {
    let pki = Pki::new();
    let data = numbered(5 * RECORD);
    for (engine, versions) in matrix() {
        let server = start(pki.accept(engine, versions));
        let free = server.call(|_host, cx| cx.free_buffers());
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        let mut wire = Vec::new();
        records(&mut client.conn, &data, &mut wire);
        assert!(wire.len() > BUFFER && wire.len() < 2 * BUFFER);
        wire.resize(BUFFER * 7 / 2, 0xab);
        stage(&server, id, &client, &wire);
        drain(&server, id);
        settled(&server, id);
        let (failures, tls_error, left) = server.call(move |host, cx| {
            let conn = host.conn(id);
            let tls_error = conn.failed.as_ref().is_some_and(is_tls_error);
            (conn.recv_failures, tls_error, cx.buffer_stats().held)
        });
        assert_eq!(failures, 1, "{engine:?}");
        assert!(tls_error, "{engine:?}");
        assert_eq!(
            left, 0,
            "buffers of the read were not returned ({engine:?})"
        );
        server.call(move |host, cx| host.close(cx, id));
        server.wait("the close", move |host| host.closed.contains_key(&id));
        let now_free = server.call(move |host, cx| {
            let (_sock, _session, held) = host.conn(id).tls.take().unwrap().into_parts();
            assert!(held.is_empty());
            cx.free_buffers()
        });
        assert_eq!(now_free, free, "{engine:?}");
        drop(client);
        server.stop();
    }
}

// Defects caught: ciphertext held behind the peer's `close_notify` that stays with the stream once the session
// takes no more, or that ends the stream with an error instead of the end. The second read brings three buffers.
// The stream holds the second (two records, `close_notify`, then bytes that are not TLS) and the third (only such
// bytes) behind it.
#[test]
fn what_is_held_behind_close_notify_is_dropped_with_it() {
    let pki = Pki::new();
    let data = numbered(10 * RECORD);
    for (engine, versions) in matrix() {
        let server = start(pki.accept(engine, versions));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        let mut wire = Vec::new();
        records(&mut client.conn, &data, &mut wire);
        client.conn.send_close_notify();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut wire).unwrap();
        }
        // `close_notify` ends in the second buffer of the second read, with more than a piece (4096 bytes, what
        // the rustls session takes at a time) of other bytes after it in that buffer.
        assert!(wire.len() > 2 * BUFFER && wire.len() + 4096 < 3 * BUFFER);
        wire.resize(BUFFER * 7 / 2, 0xab);
        stage(&server, id, &client, &wire);
        drain(&server, id);
        settled(&server, id);
        let holds = holding(&server);
        assert_eq!(holds, 2, "{engine:?}");
        let (got, end, failed, left) = server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.pump(cx);
            let end = conn.end.take().map(|end| end.map_err(|e| e.kind()));
            let failed = conn.failed.take().map(|e| e.to_string());
            (conn.got.clone(), end, failed, cx.buffer_stats().held)
        });
        assert_eq!(failed, None, "{engine:?}");
        assert_eq!(end, Some(Ok(())), "{engine:?}");
        assert!(got == data, "the plaintext differs ({engine:?})");
        assert_eq!(left, 0, "buffers stayed with the stream ({engine:?})");
        drop(client);
        server.stop();
    }
}
