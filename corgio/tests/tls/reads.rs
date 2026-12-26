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
use corgio::tls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use corgio::tls::rustls::server::WebPkiClientVerifier;
use corgio::tls::rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig};
use corgio::tls::DetachError;
use corgio::Builder;
use rcgen::{BasicConstraints, CertificateParams, CustomExtension, DnType, IsCa, Issuer, KeyPair};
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
/// The most a test stages before the runtime reads it.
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
    put(server, id, client, wire);
    settled(server, id);
    let held = server.call(move |host, cx| {
        let conn = host.conn(id);
        assert!(conn.failed.is_none(), "{:?}", conn.failed);
        cx.buffer_stats().held
    });
    assert_eq!(held, 0, "the first read was fed in whole");
}

/// Writes `wire` to the socket of connection `id` while the runtime thread waits in a job until the socket holds
/// all of it, so that the runtime reads none of it before it is all there.
fn put(server: &Server, id: u64, client: &BlockingClient, wire: &[u8]) {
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
            SockRef::from(&cx.socket(sock).unwrap())
                .set_recv_buffer_size(4 * MOST)
                .unwrap();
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
                    let n = conn.tls().read(&mut some[read..]).unwrap();
                    assert_ne!(n, 0, "unexpected end before the third buffer");
                    read += n;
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

// Defect caught: ciphertext past `close_notify` held because the plaintext queue was already over its limit when
// `close_notify` was processed (rustls reports the full queue first). A handler that reads to the end gets
// `Ok(0)` and never calls `resume`, so the stream would keep those buffers. The second read brings three buffers:
// one record of 16362 bytes of plaintext (exactly one buffer), then a record of 1000 bytes and `close_notify` at
// the start of the next buffer, then bytes that are not TLS.
#[test]
fn what_follows_close_notify_on_a_full_queue_is_dropped() {
    let pki = Pki::new();
    let tls13 = versions()[0];
    let server = start(Accept::Rustls(pki.server_config(tls13)));
    let mut client = client(server.addr(), pki.client_config(tls13));
    finish_handshake(&mut client).unwrap();
    let id = server.first_conn();
    let data = numbered(2 * 16362 + 1000);
    let mut wire = Vec::new();
    for part in [&data[..16362], &data[16362..2 * 16362], &data[2 * 16362..]] {
        client.conn.writer().write_all(part).unwrap();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut wire).unwrap();
        }
    }
    assert_eq!(
        wire.len(),
        2 * BUFFER + 1000 + 22,
        "each 16362-byte record fills one buffer"
    );
    client.conn.send_close_notify();
    while client.conn.wants_write() {
        client.conn.write_tls(&mut wire).unwrap();
    }
    wire.resize(BUFFER * 7 / 2, 0xab);
    stage(&server, id, &client, &wire);
    drain(&server, id);
    settled(&server, id);
    assert_eq!(
        holding(&server),
        0,
        "buffers past close_notify stayed with the stream"
    );
    let (got, end, failed, left) = server.call(move |host, cx| {
        let conn = host.conn(id);
        conn.pump(cx);
        let end = conn.end.take().map(|end| end.map_err(|e| e.kind()));
        let failed = conn.failed.take().map(|e| e.to_string());
        (conn.got.clone(), end, failed, cx.buffer_stats().held)
    });
    assert_eq!(failed, None);
    assert_eq!(end, Some(Ok(())));
    assert!(got == data, "the plaintext differs");
    assert_eq!(left, 0);
    drop(client);
    server.stop();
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
                assert!(!host.conn(id).tls().recv_armed(cx));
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
                Ok(stream) => stream.into_parts(),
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

/// A rustls server that asks for a client certificate, and a client whose certificate is larger than one buffer.
fn mutual(pki: &Pki, versions: Versions) -> (Arc<ServerConfig>, Arc<ClientConfig>) {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca = CertificateParams::new(Vec::new()).unwrap();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name
        .push(DnType::CommonName, "corgio reads test client ca");
    let mut roots = RootCertStore::empty();
    roots
        .add(ca.self_signed(&ca_key).unwrap().der().clone())
        .unwrap();
    let issuer = Issuer::new(ca, ca_key);
    let mut leaf = CertificateParams::new(vec![NAME.to_owned()]).unwrap();
    // A private OID nobody uses. The verifier skips unknown extensions.
    let oid = [1, 3, 6, 1, 4, 1, 55555, 1];
    leaf.custom_extensions
        .push(CustomExtension::from_oid_content(&oid, vec![0; 20000]));
    let key = KeyPair::generate().unwrap();
    let chain = vec![leaf.signed_by(&key, &issuer).unwrap().der().clone()];
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let with_cert = ClientConfig::builder_with_protocol_versions(versions)
        .with_root_certificates(RootCertStore::empty())
        .with_client_auth_cert(chain, key)
        .unwrap();
    let mut client = (*pki.client_config(versions)).clone();
    client.client_auth_cert_resolver = with_cert.client_auth_cert_resolver;
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
        .build()
        .unwrap();
    let server = ServerConfig::builder_with_protocol_versions(versions)
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(pki.server_config(versions).cert_resolver.clone());
    (Arc::new(server), Arc::new(client))
}

// Defect caught: a handler that frees the stream at the close's `Done`, as the module example did, while the
// stream still has a request in flight: `into_parts` panics and stops the runtime. The client's last handshake
// flight (its certificate, larger than one buffer), 16000 bytes of data, and then bytes that are not TLS come in
// two reads of three buffers in all. The handshake ends, so the server sends its session tickets; the bytes that
// are not TLS fail, and the handler closes the socket right there. The runtime delivers the completions queued
// before the close first, then its `Done`; passing on such a `Sent` makes the stream send what the session still
// has, and that request's completion comes after the `Done`.
#[test]
fn a_send_from_before_the_close_can_end_after_its_done() {
    let pki = Pki::new();
    let tls13 = versions()[0];
    let (server_config, client_config) = mutual(&pki, tls13);
    let server = start(Accept::Rustls(server_config));
    let free = server.call(|_host, cx| cx.free_buffers());
    let mut client = client(server.addr(), client_config);
    let conn = &mut client.conn;
    while conn.wants_write() {
        conn.write_tls(&mut client.sock).unwrap();
    }
    while conn.is_handshaking() {
        assert!(conn.read_tls(&mut client.sock).unwrap() > 0);
        conn.process_new_packets().unwrap();
    }
    let mut wire = Vec::new();
    while conn.wants_write() {
        conn.write_tls(&mut wire).unwrap();
    }
    assert!(
        wire.len() > BUFFER && wire.len() < 2 * BUFFER,
        "the last flight is {} bytes",
        wire.len()
    );
    conn.writer().write_all(&[1; 16000]).unwrap();
    while conn.wants_write() {
        conn.write_tls(&mut wire).unwrap();
    }
    assert!(wire.len() > 2 * BUFFER && wire.len() < 45000);
    wire.resize(45000, 0xab);
    let id = server.first_conn();
    let at_done = Arc::new(AtomicUsize::new(usize::MAX));
    let seen = Arc::clone(&at_done);
    server.call(move |host, _cx| {
        let mut closing = false;
        host.react = Some(Box::new(move |host, cx, token| {
            if token == id | CLOSE {
                seen.store(host.conn(id).tls().in_flight(), Relaxed);
                return false;
            }
            if !closing && host.conn(id).failed.is_some() {
                closing = true;
                host.close(cx, id);
            }
            true
        }));
    });
    put(&server, id, &client, &wire);
    server.wait("the close and the stream's last completion", move |host| {
        host.closed.contains_key(&id) && host.conn(id).tls().in_flight() == 0
    });
    let pending = at_done.load(Relaxed);
    assert!(
        pending > 0 && pending != usize::MAX,
        "the stream had {pending} requests in flight at the close's Done"
    );
    let (failures, tls_error, now_free) = server.call(move |host, cx| {
        let mut conn = host.conns.remove(&id).unwrap();
        let tls_error = conn.failed.as_ref().is_some_and(is_tls_error);
        for buf in conn.tls.take().unwrap().into_parts().2 {
            cx.release(buf);
        }
        (conn.recv_failures, tls_error, cx.free_buffers())
    });
    assert_eq!(failures, 1);
    assert!(tls_error);
    assert_eq!(now_free, free);
    drop(client);
    server.stop();
}
