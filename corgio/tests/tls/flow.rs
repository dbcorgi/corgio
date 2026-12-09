//! Receive flow and buffers: the path where the plaintext queue is full, `resume`, running out of buffers, and
//! the send limit.

use crate::common::*;
use corgio::tls::DEFAULT_BUFFER_LIMIT;
use socket2::SockRef;
use std::io::{ErrorKind, Write};
use std::thread;
use std::time::Duration;

const LEN: usize = 200 * 1024;

// The defects this test catches: treating "received plaintext buffer full" as an error; stalling because held
// ciphertext is not fed in again. The peer sends 200 KiB of plaintext at once, and the handler reads only 1 KiB
// per turn and passes with `request_turn`. So rustls's plaintext queue (16 KiB) fills up and the stream holds the
// received ciphertext.
#[test]
fn a_full_plaintext_line_holds_the_buffer_and_keeps_every_byte() {
    let pki = Pki::new();
    let policy = Policy {
        chunk: 1024,
        per_turn: true,
        ..Policy::COLLECT
    };
    let data = payload(LEN);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), policy)));
        let mut client = client(server.addr(), pki.client_config(versions));
        client.write_all(&data).unwrap();
        client.flush().unwrap();
        let id = server.first_conn();
        server.wait("the plaintext", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let (got, ended) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            (
                conn.got.clone(),
                conn.end.is_some() || conn.failed.is_some(),
            )
        });
        assert!(!ended, "the connection ended");
        assert!(got == data, "the plaintext differs");
        server.stop();
    }
}

// The defects this test catches: an implementation that re-arms the receive on `read` alone (receiving on top of
// held ciphertext, which reorders it); stalling without `resume` in a way that differs from the documentation.
// The handler reads until `WouldBlock` but does not call `resume`. Then no more plaintext arrives. Once `resume`
// is called, everything arrives.
#[test]
fn without_resume_nothing_more_arrives_and_with_it_everything_does() {
    let pki = Pki::new();
    let policy = Policy {
        resume: false,
        ..Policy::COLLECT
    };
    let data = payload(LEN);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), policy)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let sent = data.clone();
        // Writes block while the runtime is not receiving, so it writes from another thread.
        let writer = thread::spawn(move || {
            client.write_all(&sent).unwrap();
            client.flush().unwrap();
            client
        });
        let id = server.first_conn();
        server.wait("the first plaintext", move |host| {
            !host.conn(id).got.is_empty()
        });
        thread::sleep(Duration::from_millis(200));
        let stalled = server.call(move |host, _cx| host.conn(id).got.len());
        thread::sleep(Duration::from_millis(200));
        let later = server.call(move |host, _cx| host.conn(id).got.len());
        assert_eq!(later, stalled, "plaintext arrived without resume");
        assert!(stalled < LEN, "everything arrived without resume");

        server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.policy.resume = true;
            let progress = conn.tls().resume(cx).unwrap();
            conn.apply(cx, progress);
        });
        server.wait("the rest", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let got = server.call(move |host, _cx| host.conn(id).got.clone());
        assert!(got == data, "the plaintext differs");
        drop(writer.join().unwrap());
        server.stop();
    }
}

// The defects this test catches: a receive without buffers ending the connection or losing bytes; the stream's
// receive not reading once buffers come back. The peer sends while the handler holds all of the thread's buffers,
// so the stream's receive waits for buffers.
#[test]
fn running_out_of_buffers_then_returning_them_keeps_every_byte() {
    let pki = Pki::new();
    let data = payload(LEN);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        // Holds every buffer after what the server sends after the handshake (TLS 1.3 session tickets) has all
        // gone out.
        server.wait("the last flight", move |host| {
            host.conn(id).tls().in_flight() == 1
        });
        server.call(|host, cx| {
            while let Some(buf) = cx.alloc() {
                host.held.push(buf);
            }
        });
        let sent = data.clone();
        let writer = thread::spawn(move || {
            client.write_all(&sent).unwrap();
            client.flush().unwrap();
            client
        });
        let deadline = std::time::Instant::now() + TIMEOUT;
        while server.call(|_host, cx| cx.buffer_stats().waiting) == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the receive never waited"
            );
            thread::sleep(Duration::from_millis(10));
        }
        let (got, ended) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            (conn.got.len(), conn.end.is_some() || conn.failed.is_some())
        });
        assert_eq!(got, 0, "plaintext arrived without a buffer");
        assert!(!ended, "running out of buffers ended the connection");
        // Returns the buffers. The waiting receive reads in the next round without `resume`.
        server.call(|host, cx| {
            for buf in host.held.drain(..) {
                cx.release(buf);
            }
        });
        server.wait("the plaintext", move |host| {
            let conn = host.conn(id);
            conn.got.len() >= LEN || conn.end.is_some() || conn.failed.is_some()
        });
        let got = server.call(move |host, _cx| host.conn(id).got.clone());
        assert!(got == data, "the plaintext differs");
        drop(writer.join().unwrap());
        server.stop();
    }
}

// The defects this test catches: a send deferred for lack of buffers not being reported (`needs_buffers`), or
// `resume` after buffers come back not sending it. `close_write` finds no buffer, so `close_notify` stays in the
// session, and the peer sees the end only after the `resume` with buffers.
#[test]
fn a_send_deferred_for_lack_of_buffers_goes_out_on_resume() {
    use std::io::Read;
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        server.wait("the last flight", move |host| {
            host.conn(id).tls().in_flight() == 1
        });
        let (closed, deferred) = server.call(move |host, cx| {
            while let Some(buf) = cx.alloc() {
                host.held.push(buf);
            }
            let tls = host.conn(id).tls();
            let closed = tls.close_write(cx).map_err(|e| is_no_buffers(&e));
            (closed, tls.resume(cx).unwrap().needs_buffers)
        });
        assert_eq!(closed, Err(true), "close_write without a buffer");
        assert!(deferred, "the deferred send was not reported");
        let deferred = server.call(move |host, cx| {
            for buf in host.held.drain(..) {
                cx.release(buf);
            }
            host.conn(id).tls().resume(cx).unwrap().needs_buffers
        });
        assert!(!deferred, "a send was deferred with buffers free");
        // `close_notify`, then the end of the TCP stream.
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty());
        server.wait("on_done", move |host| host.conn(id).done.is_some());
        server.stop();
    }
}

// The defect this test catches: a peer that does not read makes the session pile up without end. When the peer
// does not read, `write` becomes `WouldBlock`, and the ciphertext piled up in the session is then about the limit
// (64 KiB) (the same bound as `pending_ciphertext_is_bounded_by_the_buffer_limit` in the old readiness-based
// `tests/tls/direct.rs`). The amount piled up is measured by closing the socket in the same turn as the write
// that found the limit, so no completion drains the session in between, then splitting the stream and taking it
// directly from the session. rustls counts the limit in plaintext, the OpenSSL engine in ciphertext; both stay
// within one record's overhead of it.
#[test]
fn a_peer_that_does_not_read_bounds_what_write_takes() {
    // The limit counts plaintext bytes, so it can be exceeded by the header and authentication tag of the last
    // record taken in.
    const RECORD_OVERHEAD: usize = 64;
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(None);
        let mut client = client(server.addr(), pki.client_config(versions));
        let sock = server.accepted();
        let accept = pki.accept(engine, versions);
        // Shrinks the send buffer of the runtime-side socket so the socket soon stops accepting. It detaches the
        // socket, shrinks the buffer, and attaches it again.
        let id = server.call(move |host, cx| {
            let stream = cx.detach(sock).unwrap();
            SockRef::from(&stream)
                .set_send_buffer_size(SOCKET_BUFFER)
                .unwrap();
            let sock = cx.attach(stream).unwrap();
            host.serve(cx, sock, &accept, &[], Policy::MANUAL).unwrap()
        });
        finish_handshake(&mut client).unwrap();
        server.wait("the handshake", move |host| host.conn(id).established);
        // Writes several times, giving the send room to progress, until nothing more is accepted. The last
        // write closes the socket in the same turn. A turn in between would let the runtime pass on the
        // `Sent` of a send in flight and drain the session into the kernel, which the peer's receive buffer
        // may hold whole (XNU grows it even when the application fixed it), so the measurement below would
        // race with that drain.
        const ROUNDS: usize = 10;
        let mut taken = 0;
        for round in 0..ROUNDS {
            let last = round == ROUNDS - 1;
            taken += server.call(move |host, cx| {
                let accepted = {
                    let tls = host.conn(id).tls();
                    let chunk = [7; 1024];
                    let mut accepted = 0;
                    loop {
                        match tls.write(cx, &chunk) {
                            Ok(n) => accepted += n,
                            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                            Err(e) => panic!("write: {e}"),
                        }
                        assert!(accepted < 64 * 1024 * 1024, "the stream never refused");
                    }
                    accepted
                };
                if last {
                    // Nothing runs between the write above and this close. The close ends the send in flight
                    // (cancelled, or with its result if that was already queued); what it holds is not in the
                    // session, and at most one more buffer can leave the session before the stream sees the end.
                    host.close(cx, id);
                }
                accepted
            });
            if !last {
                thread::sleep(Duration::from_millis(10));
            }
        }
        assert!(taken > 0);
        // Closing the socket ended the armed send. Then it takes the ciphertext left in the session.
        server.wait("the canceled send", move |host| {
            host.conn(id).tls().in_flight() == 0
        });
        let pending = server.call(move |host, cx| {
            let tls = host.conn(id).tls.take().unwrap();
            let (_sock, session, held) = tls.into_parts();
            if let Some(buf) = held {
                cx.release(buf);
            }
            pending_ciphertext(session)
        });
        assert!(pending > 0, "nothing was pending");
        assert!(
            pending <= DEFAULT_BUFFER_LIMIT + RECORD_OVERHEAD,
            "{pending} bytes of ciphertext were pending with a limit of {DEFAULT_BUFFER_LIMIT}"
        );
        drop(client);
        server.stop();
    }
}
