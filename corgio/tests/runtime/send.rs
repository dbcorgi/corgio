//! Sending: a send request writes at most a round's byte budget in a round even while the socket stays writable.

use crate::common::*;
use corgio::Builder;
use std::io::Read;
use std::thread;

// The buffer size and the bytes read (and sent) in one round. One round's send budget is one read's worth.
const BUFFER: usize = 16 * 1024;
const ROUND: usize = 64 * 1024;

// A server with these sizes, so that a round's send budget is `ROUND` bytes.
fn server() -> Server {
    Server::with(
        Builder::new()
            .threads(1)
            .buffer_size(BUFFER)
            .read_size(ROUND)
            .listen("127.0.0.1:0".parse().unwrap()),
    )
}

/// Catches a send that writes a whole large request in one round while the peer keeps reading. No request may
/// write more than a round's bytes (one read's worth); it ends with a partial `Sent` as after a blocked write, and
/// the rest must arrive whole and in order when the handler sends it in new requests. How much the OS takes in
/// one write is up to the OS, so only the upper bound is checked per request, and that some request stopped
/// exactly at it.
#[test]
fn a_send_ends_after_a_rounds_bytes_while_the_socket_stays_writable() {
    static DATA: [u8; 4 << 20] = [0x5a; 4 << 20];
    let server = server();
    let (mut client, sock) = server.accept();
    // Room for a whole round in the socket, so a round's bytes are written while it stays writable.
    server.call(0, move |_t, cx| {
        let socket = cx.socket(sock).unwrap();
        socket2::SockRef::from(&socket)
            .set_send_buffer_size(ROUND * 8)
            .unwrap();
    });
    // The peer reads while the runtime sends, so the socket stays writable.
    let reader = thread::spawn(move || {
        let mut got = 0;
        let mut chunk = vec![0; ROUND];
        while got < DATA.len() {
            let n = client.read(&mut chunk).unwrap();
            assert!(n > 0, "the peer closed after {got} bytes");
            assert!(
                chunk[..n].iter().all(|&byte| byte == 0x5a),
                "the bytes differ"
            );
            got += n;
        }
        got
    });

    let mut sent = 0;
    let mut at_budget = 0;
    while sent < DATA.len() {
        let offset = sent;
        server.post(0, move |_t, cx| cx.send_static(sock, &DATA[offset..], 1));
        match server.next() {
            Seen::Sent(1, Ok(n)) => {
                assert!(n > 0, "a send wrote nothing while the socket was writable");
                assert!(n <= ROUND, "a send wrote {n} bytes in one round");
                at_budget += usize::from(n == ROUND);
                sent += n;
            }
            other => panic!("after {sent} bytes: {other:?}"),
        }
    }
    assert_eq!(reader.join().unwrap(), DATA.len());
    assert!(at_budget > 0, "no send stopped at a round's budget");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

fn enqueue(t: &mut Tester, cx: &mut corgio::Context<'_, Job>, byte: u8, len: usize) {
    let mut buf = cx.alloc().unwrap();
    cx.spare(&mut buf)[..len].fill(byte);
    buf.fill(len);
    t.queue.push(buf);
}

// The second request exceeds the round's budget. Whether that budget ends inside a
// buffer or at a boundary, the suffix must go out before the buffer beyond the cap.
#[test]
fn queued_sends_keep_the_unsent_suffix_ahead_of_later_arrivals() {
    check_queued_sends(3);
    check_queued_sends(BUFFER);
}

fn check_queued_sends(prefix: usize) {
    let lengths = [1, prefix, BUFFER, BUFFER, BUFFER, BUFFER, 1];
    let batch = ROUND + prefix;
    let server = server();
    let (mut client, sock) = server.accept();
    let reader = thread::spawn(move || {
        for (i, len) in lengths.into_iter().enumerate() {
            let mut data = vec![0; len];
            client.read_exact(&mut data).unwrap();
            assert_eq!(data, vec![i as u8; len]);
        }
    });
    server.call(0, move |t, cx| {
        enqueue(t, cx, 0, 1);
        assert!(t.queue.send_next(cx, sock, 7, 5));
        for (i, len) in lengths.into_iter().enumerate().skip(1) {
            enqueue(t, cx, i as u8, len);
        }
        assert!(!t.queue.send_next(cx, sock, 7, 5));
        assert_eq!(t.queue.in_flight_bytes(), 1);
        assert_eq!(t.queue.waiting_bytes(), batch + 1);
    });
    let mut remaining = batch + 2;
    while remaining > 0 {
        let Seen::Sent(7, Ok(n)) = server.next() else {
            panic!("expected a successful send");
        };
        assert!((1..=ROUND).contains(&n));
        remaining -= n;
        server.call(0, move |t, cx| {
            t.queue.on_sent(cx, Ok(n)).unwrap();
            assert_eq!(t.queue.waiting_bytes(), remaining);
            assert_eq!(t.queue.send_next(cx, sock, 7, 5), remaining != 0);
            if remaining == batch + 1 {
                assert_eq!(t.queue.in_flight_bytes(), batch);
                assert_eq!(t.queue.waiting_bytes(), 1);
            }
            if remaining == 0 {
                assert!(t.queue.is_empty());
                assert_eq!(cx.buffer_stats().in_use, 0);
            }
        });
    }
    reader.join().unwrap();
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn discarding_keeps_in_flight_buffers_and_a_send_error_releases_the_whole_queue() {
    let server = server();
    let (_client, sock) = server.accept();
    server.call(0, move |t, cx| {
        enqueue(t, cx, 0, 0);
        assert!(!t.queue.send_next(cx, sock, 7, 1));
        enqueue(t, cx, 1, 1);
        assert!(t.queue.send_next(cx, sock, 7, 1));
        enqueue(t, cx, 2, 1);
        t.queue.discard_waiting(cx);
        assert!(!t.queue.has_waiting());
        assert_eq!(cx.buffer_stats().in_use, 1);
        cx.close(sock, 8);
    });
    let Seen::Sent(7, result) = server.next() else {
        panic!("expected the pending send before close");
    };
    assert!(matches!(server.next(), Seen::Done(8, Ok(()))));
    server.call(0, move |t, cx| {
        let _ = t.queue.on_sent(cx, result);
        assert!(t.queue.is_empty());
        assert_eq!(cx.buffer_stats().in_use, 0);
        enqueue(t, cx, 3, 1);
        enqueue(t, cx, 4, 1);
        assert!(t.queue.send_next(cx, sock, 9, 1));
        assert!(t.queue.has_waiting());
    });
    let Seen::Sent(9, Err(error)) = server.next() else {
        panic!("expected a send error on the closed socket");
    };
    server.call(0, move |t, cx| {
        let error = t.queue.on_sent(cx, Err(error)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert!(t.queue.is_empty());
        assert_eq!(cx.buffer_stats().in_use, 0);
    });
    server.runtime.stop();
    server.runtime.join().unwrap();
}
