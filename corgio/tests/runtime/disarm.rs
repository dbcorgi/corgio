//! Disarming a one-shot receive without a completion (`Context::disarm_recv`): its answer when the runtime read
//! nothing, already read data or the end, for a continuing receive, for a dead number or a socket without a
//! receive, and for a receive waiting for buffers; and that the socket receives again or moves right after.
//!
//! "Already read but not delivered" is made exact with two sockets whose one-shot receives are armed in one
//! callback while both sockets hold bytes: the round reads them in that order, so the first socket's completion
//! is delivered while the second's waits in the queue behind it, and the test calls `disarm_recv` there.
//! By default that holds while the first read does not fill its buffer. A full read is delivered before the
//! next socket is read, so the second receive is still armed there; a test of its own checks that order.

use crate::common::*;
use corgio::{Builder, Completion, Context, Handler, Sock};
use std::io::{self, ErrorKind, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc;

fn kind(result: io::Result<()>) -> Result<(), ErrorKind> {
    result.map_err(|e| e.kind())
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|at| (at % 251) as u8).collect()
}

/// Receives on token `token` until the peer's end and checks that it brought exactly `want`. Any other
/// completion fails the test.
fn expect_bytes_then_end(server: &Server, token: u64, want: &[u8]) {
    let (bytes, last) = server.drain_recv(token);
    assert!(matches!(last, Ok(None)), "{last:?}");
    assert!(
        bytes == want,
        "{} bytes received, {} sent",
        bytes.len(),
        want.len()
    );
}

/// Arms one-shot receive 1 on `x` and 2 on `y` in one callback, both sockets already holding what their peers
/// sent, and calls `disarm_recv(y)` inside the completion of receive 1, which must bring `first`. Returns that
/// answer.
fn disarm_behind(server: &Server, x: Sock, y: Sock, first: &[u8]) -> Result<(), ErrorKind> {
    let (answer, answered) = mpsc::channel();
    server.call(0, move |t, cx| {
        let mut answer = Some(answer);
        t.react = Some(Box::new(move |cx, token, _data| {
            if let (1, Some(answer)) = (token, answer.take()) {
                answer.send(kind(cx.disarm_recv(y))).unwrap();
            }
        }));
        cx.recv(x, 1);
        cx.recv(y, 2);
    });
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), false) => {
            assert!(
                bytes == first,
                "{} bytes received, {} sent",
                bytes.len(),
                first.len()
            )
        }
        other => panic!("{other:?}"),
    }
    answered.recv_timeout(TIMEOUT).unwrap()
}

// Two accepted connections, the first holding the byte `x` in its socket.
fn two_connections(server: &Server) -> ((TcpStream, Sock), (TcpStream, Sock)) {
    let (mut client_x, x) = server.accept();
    let second = server.accept();
    client_x.write_all(b"x").unwrap();
    wait_in_socket(server, x, 1);
    ((client_x, x), second)
}

/// Defects caught: `disarm_recv` of an armed one-shot receive refusing, leaving a completion to come for it, or
/// leaving the socket in a state `detach` refuses or that loses bytes. Everything the peer sends afterwards must
/// arrive on the socket attached again, complete and in order, and its end after it: a completion for token 1
/// would come before that end.
#[test]
fn an_armed_receive_is_disarmed_and_the_socket_moves_with_every_byte() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.call(0, move |_t, cx| cx.recv(sock, 1));
    let disarmed = server.call(0, move |_t, cx| {
        let disarmed = kind(cx.disarm_recv(sock));
        let stream = cx.detach(sock).unwrap();
        let sock = cx.attach_nonblocking(stream).unwrap();
        cx.recv_vectored(sock, 2);
        disarmed
    });
    assert_eq!(disarmed, Ok(()));
    let data = pattern(256 * 1024);
    client.write_all(&data).unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    expect_bytes_then_end(&server, 2, &data);
}

/// Defect caught: `disarm_recv` disarming a one-shot receive whose buffer the runtime already read and queued,
/// so the caller believes nothing was read while the buffer still comes. It must refuse with `NotFound`, and the
/// buffer must arrive afterwards with its bytes.
#[test]
fn a_receive_whose_data_was_already_read_is_not_disarmed() {
    let server = Server::start(1);
    let ((_client_x, x), (mut client_y, y)) = two_connections(&server);
    client_y.write_all(b"y").unwrap();
    wait_in_socket(&server, y, 1);
    assert_eq!(disarm_behind(&server, x, y, b"x"), Err(ErrorKind::NotFound));
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), false) => assert_eq!(bytes, b"y"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn early_delivery_leaves_the_next_short_read_armed() {
    struct Relay(Sock, mpsc::Sender<(u64, u8)>);
    impl Handler for Relay {
        type Message = ();

        fn deliver_after_read() -> bool {
            true
        }

        fn accepted(&mut self, _: &mut Context<'_, ()>, _: usize, _: Sock) {
            unreachable!()
        }

        fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, event: Completion) {
            let Completion::Recv(Ok(Some(buf)), false) = event else {
                panic!("expected a one-shot read");
            };
            self.1.send((token, cx.bytes(&buf)[0])).unwrap();
            cx.release(buf);
            if token == 1 {
                cx.disarm_recv(self.0).unwrap();
                cx.recv(self.0, 3);
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let ready = |byte| {
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(TIMEOUT)).unwrap();
        peer.write_all(&[byte]).unwrap();
        assert_eq!(stream.peek(&mut [0]).unwrap(), 1);
        (peer, stream)
    };
    let (_a, a) = ready(b'a');
    let (_b, b) = ready(b'b');
    let (tx, rx) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            let first = cx.attach(a.try_clone().unwrap()).unwrap();
            let second = cx.attach(b.try_clone().unwrap()).unwrap();
            cx.recv(first, 1);
            cx.recv(second, 2);
            Relay(second, tx.clone())
        })
        .unwrap();
    assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), (1, b'a'));
    assert_eq!(rx.recv_timeout(TIMEOUT).unwrap(), (3, b'b'));
    runtime.stop();
    runtime.join().unwrap();
}

/// Defect caught: a round that reads the next socket before it delivers a read that filled its buffer. A full
/// read (bulk data) is delivered right away, so that the handler sends the bytes on while they are in the cache;
/// reading every socket first cost bulk transfers CPU. So when receive 1 fills its buffer, the socket behind it
/// has not been read: its one-shot receive is still armed and is disarmed, and its byte stays in the socket for
/// the next receive.
#[test]
fn a_full_read_is_delivered_before_the_next_socket_is_read() {
    // The default buffer size: a one-shot receive reads one buffer, which this many bytes fill.
    const BUFFER: usize = 16 * 1024;
    let server = Server::start(1);
    let (mut client_x, x) = server.accept();
    let (mut client_y, y) = server.accept();
    let data = pattern(BUFFER);
    client_x.write_all(&data).unwrap();
    client_y.write_all(b"y").unwrap();
    wait_in_socket(&server, x, BUFFER);
    wait_in_socket(&server, y, 1);
    assert_eq!(disarm_behind(&server, x, y, &data), Ok(()));
    server.call(0, move |_t, cx| cx.recv(y, 3));
    match server.next() {
        Seen::Recv(3, Ok(Some(bytes)), false) => assert_eq!(bytes, b"y"),
        other => panic!("{other:?}"),
    }
}

/// Defect caught: the same as above for the peer's end: a one-shot receive that already read EOF must not be
/// disarmed, and its `Recv(Ok(None))` must still arrive.
#[test]
fn a_receive_whose_end_was_already_read_is_not_disarmed() {
    let server = Server::start(1);
    let ((_client_x, x), (client_y, y)) = two_connections(&server);
    client_y.shutdown(Shutdown::Write).unwrap();
    wait_in_socket(&server, y, 0);
    assert_eq!(disarm_behind(&server, x, y, b"x"), Err(ErrorKind::NotFound));
    match server.next() {
        Seen::Recv(2, Ok(None), false) => {}
        other => panic!("{other:?}"),
    }
    drop(client_y);
}

/// Defect caught: `disarm_recv` taking a continuing receive, whose read buffers may wait for delivery. It must
/// refuse with `InvalidInput` and leave the receive armed: bytes sent afterwards arrive on it.
#[test]
fn a_continuing_receive_is_not_disarmed_and_keeps_receiving() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    let disarmed = server.call(0, move |_t, cx| {
        cx.recv_vectored(sock, 1);
        kind(cx.disarm_recv(sock))
    });
    assert_eq!(disarmed, Err(ErrorKind::InvalidInput));
    client.write_all(b"after").unwrap();
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"after"),
        other => panic!("{other:?}"),
    }
}

/// Defects caught: `disarm_recv` answering `Ok` (or panicking) for a dead number, for a socket that never had a
/// receive, or for one whose one-shot receive has ended and been delivered.
#[test]
fn a_dead_number_or_a_socket_without_a_receive_gives_not_found() {
    let server = Server::start(1);
    let (_closed_client, closed) = server.accept();
    let (mut client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.close(closed, 9));
    expect_done(server.next(), 9).unwrap();
    let answers = server.call(0, move |_t, cx| {
        (kind(cx.disarm_recv(closed)), kind(cx.disarm_recv(sock)))
    });
    assert_eq!(
        answers,
        (Err(ErrorKind::NotFound), Err(ErrorKind::NotFound))
    );
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    client.write_all(b"a").unwrap();
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), false) => assert_eq!(bytes, b"a"),
        other => panic!("{other:?}"),
    }
    let answer = server.call(0, move |_t, cx| kind(cx.disarm_recv(sock)));
    assert_eq!(answer, Err(ErrorKind::NotFound));
}

/// Defect caught: a one-shot receive armed and disarmed in the same callback while bytes wait in the socket
/// still being read by the round's reading step (the socket is in the read queue then), so bytes are read and
/// dropped. The socket is detached and attached again in the same callback, and every byte must arrive there.
#[test]
fn a_receive_disarmed_where_it_was_armed_reads_nothing() {
    const LEN: usize = 32 * 1024;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    let data = pattern(LEN);
    client.write_all(&data).unwrap();
    wait_in_socket(&server, sock, LEN);
    let disarmed = server.call(0, move |_t, cx| {
        cx.recv(sock, 1);
        let disarmed = kind(cx.disarm_recv(sock));
        let stream = cx.detach(sock).unwrap();
        let sock = cx.attach_nonblocking(stream).unwrap();
        cx.recv_vectored(sock, 2);
        disarmed
    });
    assert_eq!(disarmed, Ok(()));
    client.shutdown(Shutdown::Write).unwrap();
    expect_bytes_then_end(&server, 2, &data);
}

/// Defects caught: a disarmed receive that waited for buffers staying in the wait queue (`waiting` stays 1, or
/// the socket is read for it once buffers come back), or `disarm_recv` refusing it. After the buffers come back,
/// a one-shot receive armed later with another token must get the bytes.
#[test]
fn a_receive_waiting_for_buffers_is_disarmed() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"data").unwrap();
    wait_in_socket(&server, sock, 4);
    server.call(0, move |t, cx| {
        hold_all(t, cx);
        cx.recv(sock, 1);
    });
    wait_for_waiting(&server, 1);
    let (disarmed, stats) = server.call(0, move |_t, cx| {
        assert!(cx.recv_waiting_since(sock).unwrap().is_some());
        let result = kind(cx.disarm_recv(sock));
        assert_eq!(cx.recv_waiting_since(sock).unwrap(), None);
        (result, cx.buffer_stats())
    });
    assert_eq!(disarmed, Ok(()));
    assert_eq!((stats.waiting, stats.waiting_since), (0, None));
    server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    server.post(0, move |_t, cx| cx.recv(sock, 2));
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), false) => assert_eq!(bytes, b"data"),
        other => panic!("{other:?}"),
    }
}

/// Defects caught: a receive armed again after `disarm_recv` panicking with "a receive is already pending", not
/// being read, or the old token getting the bytes. Once re-armed in the callback that disarmed it (the socket is
/// still in the read queue then), once in a later round after the socket was found empty.
#[test]
fn a_receive_can_be_armed_again_after_it_was_disarmed() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"first").unwrap();
    wait_in_socket(&server, sock, 5);
    let disarmed = server.call(0, move |_t, cx| {
        cx.recv(sock, 1);
        let disarmed = kind(cx.disarm_recv(sock));
        cx.recv(sock, 2);
        disarmed
    });
    assert_eq!(disarmed, Ok(()));
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), false) => assert_eq!(bytes, b"first"),
        other => panic!("{other:?}"),
    }
    server.call(0, move |_t, cx| cx.recv(sock, 3));
    let disarmed = server.call(0, move |_t, cx| {
        let disarmed = kind(cx.disarm_recv(sock));
        cx.recv(sock, 4);
        disarmed
    });
    assert_eq!(disarmed, Ok(()));
    client.write_all(b"second").unwrap();
    match server.next() {
        Seen::Recv(4, Ok(Some(bytes)), false) => assert_eq!(bytes, b"second"),
        other => panic!("{other:?}"),
    }
}
