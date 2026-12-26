//! Closing and dead numbers. A close ends after the pending requests are cancelled, a request on a closed
//! number ends with `NotFound` without panicking, a write on an old number does not go to a new connection
//! even when the new connection gets the same fd number, and a socket whose event was already fetched is not
//! read any more once it is closed in that round.

use crate::common::*;
use corgio::{Completion, Context, Handler, Sock};
use std::io::{ErrorKind, Read, Write};
use std::sync::mpsc::{self, Sender};
use std::thread;
use std::time::Duration;

#[test]
fn a_write_to_a_closed_sock_does_not_reach_the_connection_that_reuses_its_fd() {
    let server = Server::start(1);
    let (_old_client, old) = server.accept();
    server.post(0, move |_t, cx| cx.close(old, 1));
    expect_done(server.next(), 1).unwrap();

    // The next connection is likely to get the closed fd number. Whether it does or not, the old number does not
    // point to the new connection.
    let (mut new_client, new) = server.accept();
    assert_ne!(new, old);
    server.post(0, move |t, cx| send_bytes(t, cx, old, b"stale", 2));
    match server.next() {
        Seen::Sent(2, Err(error)) => assert_eq!(error.kind(), ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
    new_client
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let error = new_client.read(&mut [0; 16]).unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "{error}"
    );

    // A write on the new number goes to the new connection.
    server.post(0, move |t, cx| send_bytes(t, cx, new, b"fresh", 3));
    assert!(matches!(server.next(), Seen::Sent(3, Ok(5))));
    new_client.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut got = [0; 5];
    new_client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"fresh");
}

#[test]
fn close_cancels_pending_requests_and_a_closed_sock_answers_not_found() {
    let server = Server::start(1);
    // The client does not read. Send until the write blocks.
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.recv_vectored(sock, 10));
    let mut sent = 0;
    loop {
        // Fill one buffer to the end of its free space and send it. One buffer is full regardless of the buffer
        // size setting.
        server.post(0, move |t, cx| {
            let mut buf = cx.alloc().expect("a free buffer");
            let len = {
                let mut spare = cx.spare(&mut buf);
                spare.fill(7);
                spare.len()
            };
            buf.fill(len);
            cx.send(sock, &buf, 20);
            t.sending.push((20, buf));
        });
        match server.quiet(Duration::from_millis(300)) {
            Some(Seen::Sent(20, Ok(n))) => sent += n,
            None => break,
            other => panic!("{other:?}"),
        }
        assert!(sent < 1 << 30, "the send never blocked");
    }

    // The close ends after the pending receive and send are cancelled.
    server.post(0, move |_t, cx| cx.close(sock, 30));
    match server.next() {
        Seen::Recv(10, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    match server.next() {
        Seen::Sent(20, Err(error)) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 30).unwrap();

    // After receiving the late cancellations, closing or sending again on the same number does not panic and is
    // NotFound.
    server.post(0, move |t, cx| {
        cx.close(sock, 31);
        send_bytes(t, cx, sock, b"late", 32);
    });
    let error = expect_done(server.next(), 31).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);
    match server.next() {
        Seen::Sent(32, Err(error)) => assert_eq!(error.kind(), ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
}

#[test]
fn every_request_on_a_dead_sock_ends_with_not_found() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.close(sock, 1));
    expect_done(server.next(), 1).unwrap();

    let sync = server.call(0, move |_t, cx| {
        cx.recv_vectored(sock, 2);
        cx.recv(sock, 3);
        cx.cancel_recv(sock, 4);
        cx.shutdown_write(sock, 5);
        // A send on a dead number does not mark the buffer as sending. It can be released right away.
        let buf = cx.alloc().unwrap();
        cx.send(sock, &buf, 6);
        cx.release(buf);
        [
            cx.peer_addr(sock).unwrap_err().kind(),
            cx.local_addr(sock).unwrap_err().kind(),
            match cx.detach(sock) {
                Err(corgio::DetachError::Closed(error)) => error.kind(),
                other => panic!("a dead number gave {other:?}"),
            },
        ]
    });
    assert_eq!(sync, [ErrorKind::NotFound; 3]);
    for token in [2, 3] {
        match server.next() {
            Seen::Recv(t, Err(error), false) if t == token => {
                assert_eq!(error.kind(), ErrorKind::NotFound)
            }
            other => panic!("{other:?}"),
        }
    }
    for token in [4, 5] {
        let error = expect_done(server.next(), token).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
    }
    match server.next() {
        Seen::Sent(6, Err(error)) => assert_eq!(error.kind(), ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
}

#[test]
fn send_vectored_on_a_dead_sock_ends_with_not_found() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.close(sock, 1));
    expect_done(server.next(), 1).unwrap();

    server.post(0, move |_t, cx| {
        let bufs = [cx.alloc().unwrap(), cx.alloc().unwrap()];
        cx.send_vectored(sock, &bufs, None, 2);
        // A send on a dead number does not mark the buffers as sending. They can be released right away.
        for buf in bufs {
            cx.release(buf);
        }
    });
    match server.next() {
        Seen::Sent(2, Err(error)) => assert_eq!(error.kind(), ErrorKind::NotFound),
        other => panic!("{other:?}"),
    }
}

// The close token of the socket being closed.
const VICTIM_CLOSED: u64 = 100;

enum Ask {
    // Close connection 1 where the next connection is accepted.
    Arm,
    // Hold the thread for this long.
    Hold(Duration),
}

// A handler that arms a continuous receive on each accepted connection (the token is the accept order) and
// reports what it saw. After it gets `Arm`, it closes connection 1 where it accepts the next connection.
// Accepting runs after the round's events are recorded on the sockets and before the receives are read.
struct CloseOnAccept {
    seen: Sender<Seen>,
    socks: Vec<Sock>,
    victim: Option<Sock>,
}

impl Handler for CloseOnAccept {
    type Message = Ask;

    fn accepted(&mut self, cx: &mut Context<'_, Ask>, _listener: usize, sock: Sock) {
        match self.victim.take() {
            Some(victim) => cx.close(victim, VICTIM_CLOSED),
            None => {
                cx.recv_vectored(sock, self.socks.len() as u64);
                self.socks.push(sock);
            }
        }
        self.seen.send(Seen::Accepted(sock)).unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, Ask>, token: u64, completion: Completion) {
        let seen = match completion {
            Completion::Recv(result, more) => {
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let bytes = cx.bytes(&buf).to_vec();
                        cx.release(buf);
                        bytes
                    })
                });
                Seen::Recv(token, result, more)
            }
            Completion::Sent(result, None) => Seen::Sent(token, result),
            Completion::Done(result) => Seen::Done(token, result),
            other => panic!("unexpected completion: {other:?}"),
        };
        self.seen.send(seen).unwrap();
    }

    fn message(&mut self, _cx: &mut Context<'_, Ask>, ask: Ask) {
        match ask {
            Ask::Arm => self.victim = Some(self.socks[1]),
            Ask::Hold(hold) => thread::sleep(hold),
        }
    }
}

// Moved from the old readiness-based test (`event_already_fetched_for_a_closed_id_is_dropped` in
// `tests/stale_id.rs`). One round's Poll fetches the read events of two connections together, and one of them
// is closed in the same round before the receives are read. The closed side's receive ends only with a
// cancellation and is not read through the event already fetched.
#[test]
fn event_already_fetched_for_a_closed_sock_is_dropped() {
    let (seen, seen_rx) = mpsc::channel();
    let runtime = corgio::Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| CloseOnAccept {
            seen: seen.clone(),
            socks: Vec::new(),
            victim: None,
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    let next = || seen_rx.recv_timeout(TIMEOUT).unwrap();
    let mut clients = [connect(addr), connect(addr)];
    for _ in 0..2 {
        assert!(matches!(next(), Seen::Accepted(_)));
    }

    // While the thread is held, put data on the two connections and make a third connection. The next round's
    // Poll fetches all three together.
    runtime.handle().send(0, Ask::Arm).unwrap();
    runtime
        .handle()
        .send(0, Ask::Hold(Duration::from_millis(300)))
        .unwrap();
    thread::sleep(Duration::from_millis(100));
    for client in &mut clients {
        client.write_all(b"x").unwrap();
    }
    let _third = connect(addr);

    let (mut kept, mut canceled, mut closed, mut third) = (false, false, false, false);
    while !(kept && canceled && closed && third) {
        match next() {
            Seen::Accepted(_) => third = true,
            Seen::Recv(0, Ok(Some(bytes)), true) => {
                assert_eq!(bytes, b"x");
                kept = true;
            }
            Seen::Recv(1, Err(error), false) => {
                assert!(is_canceled(&error), "{error}");
                canceled = true;
            }
            Seen::Done(VICTIM_CLOSED, result) => {
                result.unwrap();
                closed = true;
            }
            other => panic!("the closed connection was read or something else came: {other:?}"),
        }
    }
    if let Ok(other) = seen_rx.recv_timeout(Duration::from_millis(200)) {
        panic!("{other:?} came after the close");
    }
    runtime.stop();
    runtime.join().unwrap();
}
