//! Endings and errors: bytes after `close_notify`, only TCP closed, a send error and reading, `close_write`.

use crate::common::*;
use socket2::SockRef;
use std::io::{ErrorKind, Read, Write};
use std::net::Shutdown;
use std::thread;
use std::time::Duration;

// Waits for the connection's reading to end, and fetches the plaintext read and the end (its kind, if an error).
fn ended(server: &Server, id: u64) -> (Vec<u8>, Result<(), ErrorKind>) {
    server.wait("the end of the read", move |host| {
        let conn = host.conn(id);
        conn.end.is_some() || conn.failed.is_some()
    });
    server.call(move |host, _cx| {
        let conn = host.conn(id);
        if let Some(e) = &conn.failed {
            panic!("the stream failed: {e}");
        }
        let end = conn.end.as_ref().unwrap().as_ref().map_err(|e| e.kind());
        (conn.got.clone(), end.copied())
    })
}

// Defects this test catches: spinning on bytes after `close_notify` by repeating `read_tls`'s `Ok(0)` (the test
// then does not finish within the timeout), and losing the plaintext before `close_notify`. The peer puts
// plaintext, `close_notify`, and 16 non-TLS bytes into one buffer and writes it at once. Bytes after
// `close_notify` are silently discarded as rustls does (RFC 8446 6.1), so the read ends with `Ok(0)`. The test
// covers both the case where `close_notify` ends inside one piece of rustls's `read_tls` (4096 bytes) and the
// case where it ends exactly at that boundary and takes the `Ok(0)` branch.
#[test]
fn bytes_after_close_notify_are_dropped_after_the_plaintext() {
    let pki = Pki::new();
    for aligned in [false, true] {
        for (engine, versions) in matrix() {
            let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
            let mut client = client(server.addr(), pki.client_config(versions));
            finish_handshake(&mut client).unwrap();
            let (wire, plain) = close_notify_then_junk(&mut client.conn, aligned);
            client.sock.write_all(&wire).unwrap();
            let id = server.first_conn();
            let (got, end) = ended(&server, id);
            assert!(got == plain, "the plaintext differs (aligned {aligned})");
            assert_eq!(end, Ok(()), "aligned {aligned}");
            server.stop();
        }
    }
}

// Defect this test catches: getting stuck on `WouldBlock` because a receive's EOF is not reported to the session.
// The peer closes TCP after the plaintext without `close_notify`.
#[test]
fn a_tcp_close_without_close_notify_is_unexpected_eof() {
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        let plain = payload(10_000);
        client.write_all(&plain).unwrap();
        client.flush().unwrap();
        // Sends only a TCP FIN, without close_notify. Dropping the socket would send an RST because of unread
        // bytes (the TLS 1.3 session ticket), so only the sending side is closed and the socket is held until the
        // end.
        client.sock.shutdown(Shutdown::Write).unwrap();
        let id = server.first_conn();
        let (got, end) = ended(&server, id);
        assert!(got == plain, "the plaintext differs");
        assert_eq!(end, Err(ErrorKind::UnexpectedEof));
        drop(client);
        server.stop();
    }
}

// Defect this test catches: `read` returning a send error. The peer sends plaintext and `close_notify` and closes
// the socket with an RST. Even when the runtime gets a send error while writing, `read` first yields the
// plaintext and `Ok(0)`, and the next `write` returns the error.
#[test]
fn a_send_error_does_not_hide_what_was_received() {
    const WORDS: &[u8] = b"last words";
    let pki = Pki::new();
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::MANUAL)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        // Sends the plaintext and close_notify in one write so that they arrive together in one receive.
        client.conn.writer().write_all(WORDS).unwrap();
        client.conn.send_close_notify();
        let mut wire = Vec::new();
        while client.conn.wants_write() {
            client.conn.write_tls(&mut wire).unwrap();
        }
        client.sock.write_all(&wire).unwrap();
        let id = server.first_conn();
        // The plaintext and close_notify are in the session. No further receive is armed.
        server.wait("the plaintext", move |host| {
            let tls = host.conn(id).tls();
            tls.buffered_plaintext() == WORDS.len() && tls.in_flight() == 0
        });
        SockRef::from(&client.sock)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        // Gives the RST time to arrive.
        thread::sleep(Duration::from_millis(100));

        // The write accepts it. The send then ends with an error.
        let taken = server.call(move |host, cx| host.conn(id).tls().write(cx, b"reply").unwrap());
        assert_eq!(taken, 5);
        server.wait("the failed send", move |host| {
            host.conn(id).tls().in_flight() == 0
        });

        let (first, second, write) = server.call(move |host, cx| {
            let tls = host.conn(id).tls();
            let mut buf = [0; 64];
            let first = tls.read(&mut buf).map(|n| buf[..n].to_vec());
            let second = tls.read(&mut buf);
            let write = tls.write(cx, b"more").map_err(|e| e.kind());
            (
                first.map_err(|e| e.kind()),
                second.map_err(|e| e.kind()),
                write,
            )
        });
        assert_eq!(first, Ok(WORDS.to_vec()));
        assert_eq!(second, Ok(0));
        let error = write.expect_err("the write after a failed send");
        assert_ne!(error, ErrorKind::WouldBlock);
        server.stop();
    }
}

// Defects this test catches: the FIN going out before the remaining ciphertext (putting in `shutdown_write`
// while sending panics), and `close_notify` going out twice. The runtime writes 300 KiB and immediately calls
// `close_write` twice. The peer reads slowly, receives all the plaintext, then sees `close_notify`, and after
// that the socket has only the end of the TCP stream.
//
// The peer reads the 5-byte record header and the body separately and feeds them to `read_tls`. Fed at once,
// rustls would silently discard a second `close_notify` in the same piece as the first, and the duplicate would
// go unnoticed.
#[test]
fn close_write_sends_close_notify_once_after_the_data_and_then_fin() {
    let pki = Pki::new();
    let data = payload(300 * 1024);
    for (engine, versions) in matrix() {
        let server = Server::start(Some((pki.accept(engine, versions), Policy::COLLECT)));
        let mut client = client(server.addr(), pki.client_config(versions));
        finish_handshake(&mut client).unwrap();
        let id = server.first_conn();
        server.wait("the handshake", move |host| host.conn(id).established);
        let sent = data.clone();
        server.call(move |host, cx| {
            let conn = host.conn(id);
            conn.out = sent;
            conn.close_when_drained = true;
            conn.write_out(cx);
        });
        let mut received = Vec::new();
        let mut plain = vec![0; 32 * 1024];
        'records: loop {
            let mut head = [0; 5];
            client.sock.read_exact(&mut head).unwrap();
            let mut body = vec![0; usize::from(u16::from_be_bytes([head[3], head[4]]))];
            client.sock.read_exact(&mut body).unwrap();
            for part in [&head[..], &body[..]] {
                let mut part = part;
                while !part.is_empty() {
                    assert!(client.conn.read_tls(&mut part).unwrap() > 0);
                }
            }
            client.conn.process_new_packets().unwrap();
            loop {
                match client.conn.reader().read(&mut plain) {
                    // close_notify was received.
                    Ok(0) => break 'records,
                    Ok(n) => received.extend_from_slice(&plain[..n]),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) => panic!("read: {e}"),
                }
            }
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            received == data,
            "the peer did not receive exactly the data"
        );
        // After close_notify only the end of the TCP stream comes. If close_notify had gone out once more, that
        // record would remain in the socket and be read here.
        assert_eq!(client.sock.read(&mut [0; 64]).unwrap(), 0);
        server.wait("on_done", move |host| host.conn(id).done.is_some());
        let (done, closes) = server.call(move |host, _cx| {
            let conn = host.conn(id);
            let closes: Vec<bool> = conn.closed_write.iter().map(Result::is_ok).collect();
            (conn.done.as_ref().unwrap().is_ok(), closes)
        });
        assert!(done, "the write side did not close cleanly");
        assert_eq!(closes, [true, true]);
        server.stop();
    }
}
