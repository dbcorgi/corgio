//! Receiving: a receive without buffers waits for them in order and leaves the last 4 to `alloc`, EOF always
//! comes after the data once the peer finishes sending, and a reset ends with an error. One-shot receive and
//! receive cancellation.

use crate::common::*;
use corgio::Sock;
use std::io::{ErrorKind, Write};
use std::net::Shutdown;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

// The free buffers receives leave to `alloc`.
const RESERVED: usize = 4;

/// Defects caught: a receive without buffers ending instead of waiting, reading into the reserve, or not reading
/// once buffers come back; wrong `waiting` and `deferred`.
#[test]
fn a_receive_without_buffers_waits_and_reads_once_buffers_come_back() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"data").unwrap();
    thread::sleep(Duration::from_millis(50));

    // A receive armed while every buffer is held waits.
    server.call(0, move |t, cx| {
        hold_all(t, cx);
        cx.recv_vectored(sock, 1);
    });
    let stats = wait_for_waiting(&server, 1);
    assert_eq!(stats.deferred, 1);
    let since = stats.waiting_since.unwrap();
    assert_eq!(
        server.call(0, move |_, cx| {
            assert!(!cx.finish_recv(sock, 1));
            cx.recv_waiting_since(sock).unwrap()
        }),
        Some(since)
    );
    assert!(server.quiet(Duration::from_millis(100)).is_none());

    // Returning only the reserve does not wake it.
    server.call(0, |t, cx| {
        for buf in t.held.drain(..RESERVED) {
            cx.release(buf);
        }
    });
    if let Some(seen) = server.quiet(Duration::from_millis(100)) {
        panic!("read into the reserve: {seen:?}");
    }
    let still = server.call(0, |_t, cx| cx.buffer_stats());
    assert_eq!(still.waiting_since, Some(since));
    assert_eq!(still.returned - stats.returned, RESERVED as u64);

    // One buffer more, and it reads the data that was waiting, still armed.
    server.call(0, |t, cx| cx.release(t.held.pop().unwrap()));
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"data"),
        other => panic!("{other:?}"),
    }
    let stats = server.call(0, move |t, cx| {
        assert_eq!(cx.recv_waiting_since(sock).unwrap(), None);
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.buffer_stats()
    });
    assert_eq!((stats.waiting, stats.deferred), (0, 1));
    assert_eq!(stats.waiting_since, None);
    assert_eq!(stats.returned, stats.limit as u64 + 1);
}

/// Defects caught: waiting receives reading out of order, a receive armed while others wait reading before
/// them although buffers came back, or the thread going to sleep with receives waiting although a completion
/// callback returned buffers. With 64 buffers (1 MiB), the pool never wakes the thread to release memory, so
/// nothing else wakes it.
#[test]
fn waiting_receives_read_in_order_and_a_new_receive_does_not_overtake_them() {
    let server = Server::with(
        corgio::Builder::new()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let mut clients = Vec::new();
    let mut socks: Vec<Sock> = Vec::new();
    for byte in b"abcd" {
        let (mut client, sock) = server.accept();
        client.write_all(&[*byte]).unwrap();
        clients.push(client);
        socks.push(sock);
    }
    thread::sleep(Duration::from_millis(50));
    let armed = socks.clone();
    server.call(0, move |t, cx| {
        hold_all(t, cx);
        for (at, &sock) in armed[..3].iter().enumerate() {
            cx.recv_vectored(sock, at as u64 + 1);
        }
    });
    let stats = wait_for_waiting(&server, 3);
    assert_eq!(stats.deferred, 3);

    // Enough buffers for one read come back, and a fourth receive is armed in the same round.
    let last = socks[3];
    server.call(0, move |t, cx| {
        for buf in t.held.drain(..=RESERVED) {
            cx.release(buf);
        }
        cx.recv_vectored(last, 4);
    });
    let mut order = Vec::new();
    while order.len() < 4 {
        match server.next() {
            Seen::Recv(token, Ok(Some(bytes)), true) => {
                assert_eq!(bytes, [b'a' + token as u8 - 1]);
                order.push(token);
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(order, [1, 2, 3, 4]);
    wait_for_waiting(&server, 0);
    server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    drop(clients);
}

#[test]
fn finish_recv_allows_immediate_rearm_without_an_old_final_completion() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |_, cx| cx.recv_vectored(sock, 1));
    client.write_all(b"x").unwrap();
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"x"),
        other => panic!("{other:?}"),
    }
    // Wait past the next read phase (WouldBlock on Windows). Two messages can run in one round.
    server.post(0, |_, cx| {
        cx.set_timer_after(Duration::ZERO, 3);
    });
    assert!(matches!(server.next(), Seen::Timer(3)));
    server.call(0, move |_, cx| {
        assert!(!cx.finish_recv(sock, 2));
        assert!(cx.finish_recv(sock, 1));
        cx.recv_vectored(sock, 2);
    });
    client.write_all(b"next").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let (bytes, last) = server.drain_recv(2);
    assert_eq!(bytes, b"next");
    assert!(matches!(last, Ok(None)));
    assert!(!server.call(0, move |_, cx| cx.finish_recv(sock, 2)));
}

#[test]
fn data_followed_by_a_shutdown_ends_with_eof() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"hello").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    server.post(0, move |_t, cx| cx.recv_vectored(sock, 1));
    let (bytes, last) = server.drain_recv(1);
    assert_eq!(bytes, b"hello");
    assert!(matches!(last, Ok(None)), "{last:?}");
}

#[test]
fn data_followed_by_a_reset_ends_with_an_error() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"lost").unwrap();
    // Sends RST instead of FIN on close.
    socket2::SockRef::from(&client)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client);
    thread::sleep(Duration::from_millis(50));
    server.post(0, move |_t, cx| cx.recv_vectored(sock, 1));
    let (_bytes, last) = server.drain_recv(1);
    assert!(last.is_err(), "{last:?}");
    assert!(!server.call(0, move |_, cx| cx.finish_recv(sock, 1)));
}

#[test]
fn a_single_receive_ends_with_its_buffer_and_a_receive_can_be_canceled() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    client.write_all(b"a").unwrap();
    match server.next() {
        Seen::Recv(1, Ok(Some(bytes)), false) => assert_eq!(bytes, b"a"),
        other => panic!("{other:?}"),
    }

    // With no armed receive, the cancel request ends with NotFound.
    server.post(0, move |_t, cx| cx.cancel_recv(sock, 2));
    let error = expect_done(server.next(), 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);

    // The armed receive ends as cancelled, and after that the cancel request ends.
    server.post(0, move |_t, cx| {
        cx.recv_vectored(sock, 3);
        cx.cancel_recv(sock, 4);
    });
    match server.next() {
        Seen::Recv(3, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 4).unwrap();

    // Re-arming after the cancel receives the data that arrived meanwhile.
    client.write_all(b"b").unwrap();
    server.post(0, move |_t, cx| cx.recv_vectored(sock, 5));
    match server.next() {
        Seen::Recv(5, Ok(Some(bytes)), true) => assert_eq!(bytes, b"b"),
        other => panic!("{other:?}"),
    }
}

/// Review P3. Defect caught: a receive re-armed on the same socket right after `cancel_recv` panics with "a
/// receive is already pending", or bytes received before the cancel or after it are lost or reordered. While data
/// flows, cancel and re-arm are repeated many times.
#[test]
fn a_receive_rearmed_right_after_cancel_recv_keeps_every_byte() {
    const LEN: usize = 8 << 20;
    const CYCLES: u64 = 50;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // Once before data arrives: arm a receive, let the round pass, cancel, and re-arm right away. There is no data
    // to receive, so the old receive ends only with `ECANCELED`.
    server.post(0, move |_t, cx| cx.recv_vectored(sock, 1));
    thread::sleep(Duration::from_millis(50));
    server.post(0, move |_t, cx| {
        cx.cancel_recv(sock, 2);
        cx.recv_vectored(sock, 3);
    });
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 2).unwrap();
    let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
    let sent = data.clone();
    // The writer sends the next piece after each completed cancel, so cycles happen however fast bytes arrive;
    // once the test drops `more`, it sends the rest without waiting.
    let (more, pieces) = mpsc::channel::<()>();
    let mut more = Some(more);
    let writer = thread::spawn(move || {
        for piece in sent.chunks(LEN / (CYCLES as usize + 1)) {
            let _ = pieces.recv();
            client.write_all(piece).unwrap();
        }
        client
    });
    more.as_ref().unwrap().send(()).unwrap();
    let mut got = Vec::with_capacity(LEN);
    // The token of the current receive, the token of the old receive waiting to end after the cancel, and the
    // token of the cancel request not yet completed.
    let (mut current, mut old, mut cancel) = (3u64, None::<u64>, None::<u64>);
    let mut cycles = 0;
    while got.len() < LEN {
        match server.next() {
            // The old receive's remaining data comes before the re-armed receive.
            Seen::Recv(t, Ok(Some(bytes)), true) if Some(t) == old => got.extend_from_slice(&bytes),
            Seen::Recv(t, Err(error), false) if Some(t) == old => {
                assert!(is_canceled(&error), "{error}");
                old = None;
            }
            Seen::Done(t, result) if Some(t) == cancel => {
                result.unwrap();
                cancel = None;
                if cycles < CYCLES {
                    more.as_ref().unwrap().send(()).unwrap();
                } else {
                    more = None;
                }
            }
            Seen::Recv(t, Ok(Some(bytes)), true) if t == current => {
                assert!(old.is_none(), "the new receive overtook the canceled one");
                got.extend_from_slice(&bytes);
                if cancel.is_none() && cycles < CYCLES {
                    cycles += 1;
                    let (canceled, next, done) = (current, current + 2, current + 1);
                    server.post(0, move |_t, cx| {
                        cx.cancel_recv(sock, done);
                        cx.recv_vectored(sock, next);
                    });
                    (old, cancel, current) = (Some(canceled), Some(done), next);
                }
            }
            other => panic!("after {} bytes: {other:?}", got.len()),
        }
    }
    // It must go through a few repetitions.
    assert!(cycles >= 2, "{cycles} cycles");
    assert!(got == data, "the bytes differ");
    drop(writer.join().unwrap());
}

/// Review P3-6. Defect caught: a cancelled receive drops data received before the cancel arrived, or the data of
/// the re-armed receive comes before it. **Inside** every eighth data completion, the receive is cancelled and
/// re-armed right away. So data completions of the old receive that the runtime already read and queued can
/// remain after the cancel (a cancel from a message runs before the round's read, when nothing is queued).
#[test]
fn a_receive_canceled_inside_its_own_completion_keeps_every_byte() {
    const LEN: usize = 16 << 20;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // Tokens: receives are 1, 3, 5…, and the `Done` of the cancel that ends a receive is the receive token + 1.
    server.post(0, move |t, cx| {
        let (mut current, mut seen) = (1u64, 0u32);
        t.react = Some(Box::new(move |cx, token, data| {
            if token != current || !data {
                return;
            }
            seen += 1;
            if seen % 8 == 0 {
                cx.cancel_recv(sock, current + 1);
                current += 2;
                cx.recv_vectored(sock, current);
            }
        }));
        cx.recv_vectored(sock, 1);
    });
    let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
    let sent = data.clone();
    let writer = thread::spawn(move || {
        client.write_all(&sent).unwrap();
        client
    });
    let mut got = Vec::with_capacity(LEN);
    // The test side follows the runtime's order exactly.
    let (mut current, mut seen, mut old) = (1u64, 0u32, Vec::<u64>::new());
    let mut cancels = 0;
    while got.len() < LEN {
        match server.next() {
            Seen::Recv(t, Ok(Some(bytes)), true) if old.contains(&t) => {
                assert_eq!(Some(&t), old.first(), "an older receive is still open");
                got.extend_from_slice(&bytes);
            }
            Seen::Recv(t, Err(error), false) if old.first() == Some(&t) => {
                assert!(is_canceled(&error), "{error}");
                old.remove(0);
            }
            Seen::Done(t, result) if t % 2 == 0 => result.unwrap(),
            Seen::Recv(t, Ok(Some(bytes)), true) if t == current => {
                assert!(old.is_empty(), "the new receive overtook the canceled one");
                got.extend_from_slice(&bytes);
                seen += 1;
                if seen % 8 == 0 {
                    old.push(current);
                    current += 2;
                    cancels += 1;
                }
            }
            other => panic!("after {} bytes: {other:?}", got.len()),
        }
    }
    assert!(cancels >= 2, "{cancels} cancels");
    assert!(got == data, "the bytes differ");
    drop(writer.join().unwrap());
}

/// Review P2-4. Defect caught: a peer reset that arrives together with the cancel is dropped and the old receive
/// ends as "cancelled", so the re-armed receive sees EOF instead of the reset (a socket error is cleared once
/// read). X's data and Y's reset are made to arrive in the same round, and Y is cancelled and re-armed inside
/// X's data completion.
#[test]
fn a_reset_racing_a_cancel_ends_the_old_receive_with_the_reset() {
    let server = Server::start(1);
    let (mut client_x, x) = server.accept();
    let (client_y, y) = server.accept();
    server.post(0, move |t, cx| {
        cx.recv_vectored(x, 1);
        cx.recv_vectored(y, 2);
        let mut fired = false;
        t.react = Some(Box::new(move |cx, token, data| {
            if token == 1 && data && !fired {
                fired = true;
                cx.cancel_recv(y, 10);
                cx.recv_vectored(y, 3);
            }
        }));
    });
    thread::sleep(Duration::from_millis(50));
    // While the runtime thread is held for a moment, writes one byte to X and resets Y.
    server.post(0, |_t, _cx| thread::sleep(Duration::from_millis(200)));
    thread::sleep(Duration::from_millis(50));
    client_x.write_all(b"x").unwrap();
    socket2::SockRef::from(&client_y)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client_y);
    let (mut old, mut done, mut new) = (None, None, None);
    while old.is_none() || done.is_none() || new.is_none() {
        match server.next() {
            Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"x"),
            Seen::Recv(2, result, false) => old = Some(result),
            Seen::Done(10, result) => done = Some(result),
            Seen::Recv(3, result, false) => new = Some(result),
            other => panic!("{other:?}"),
        }
    }
    let old = old.unwrap();
    assert!(
        matches!(&old, Err(error) if error.kind() == ErrorKind::ConnectionReset),
        "the old receive ended with {old:?}"
    );
    // Both arrive while the runtime thread is held, so the runtime reads both in the round that delivers X's data:
    // the reset has ended the old receive before the cancel.
    let done = done.unwrap();
    assert_eq!(done.unwrap_err().kind(), ErrorKind::NotFound);
    drop(client_x);
}

/// Defects caught: a receive reading the last buffers so that `alloc` finds none, or not reading again once the
/// handler returns what it held. The handler holds every received buffer while the peer keeps sending.
#[test]
fn receives_stop_at_the_reserve_and_alloc_still_gets_it() {
    // Starts with 64 buffers (1 MiB) so that they run out quickly.
    let server = Server::with(
        corgio::Builder::new()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (mut client, sock) = server.accept();
    server.call(0, move |t, cx| {
        t.keep = Some(1);
        cx.recv_vectored(sock, 1);
    });
    let writer = thread::spawn(move || {
        let _ = client.write_all(&vec![7; 4 << 20]);
        client
    });
    let stats = wait_for_waiting(&server, 1);
    assert_eq!((stats.held, stats.in_use), (64 - RESERVED, 64 - RESERVED));
    let mut received = 0;
    for seen in server.seen.try_iter() {
        match seen {
            Seen::Recv(1, Ok(Some(_)), true) => received += 1,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(received, 64 - RESERVED);

    // `alloc` gets the reserve.
    let (free, allocated) = server.call(0, |t, cx| {
        let free = cx.free_buffers();
        let mut allocated = 0;
        while let Some(buf) = cx.alloc() {
            t.held.push(buf);
            allocated += 1;
        }
        (free, allocated)
    });
    assert_eq!((free, allocated), (RESERVED, RESERVED));

    // Once the held buffers come back, the waiting receive reads again.
    server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    match server.next() {
        Seen::Recv(1, Ok(Some(_)), true) => {}
        other => panic!("{other:?}"),
    }
    drop(writer);
}

/// Defects caught: a receive that read once after waiting not being read again although its socket has more
/// (it must go back to the read queue as an armed receive does), or staying marked as waiting. The peer sends
/// 64 KiB once and nothing after, so no new event comes for the rest.
#[test]
fn a_receive_that_waited_reads_everything_left_without_new_data() {
    const LEN: usize = 64 * 1024;
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(&vec![7; LEN]).unwrap();
    thread::sleep(Duration::from_millis(50));
    server.call(0, move |t, cx| {
        hold_all(t, cx);
        cx.recv_vectored(sock, 1);
    });
    wait_for_waiting(&server, 1);
    server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    let mut received = 0;
    while received < LEN {
        match server.next() {
            Seen::Recv(1, Ok(Some(bytes)), true) => received += bytes.len(),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(received, LEN);
    // The receive is an armed one again: it can be cancelled.
    server.call(0, move |_t, cx| cx.cancel_recv(sock, 2));
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    match server.next() {
        Seen::Done(2, Ok(())) => {}
        other => panic!("{other:?}"),
    }
    drop(client);
}

/// Defect caught: a read that may fill several buffers taking buffers out of the reserve. With seven buffers
/// free and 64 KiB to read, the first read takes one buffer and fills it, so the next read may fill four; it
/// must take only the two above the reserve.
#[test]
fn a_read_of_several_buffers_leaves_the_reserve() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(&vec![7; 64 * 1024]).unwrap();
    thread::sleep(Duration::from_millis(50));
    server.call(0, move |t, cx| {
        hold_all(t, cx);
        for buf in t.held.drain(..RESERVED + 3) {
            cx.release(buf);
        }
        t.keep = Some(1);
        cx.recv_vectored(sock, 1);
    });
    let deadline = Instant::now() + TIMEOUT;
    let (stats, free) = loop {
        let now = server.call(0, |_t, cx| (cx.buffer_stats(), cx.free_buffers()));
        if now.0.held >= 3 {
            break now;
        }
        assert!(Instant::now() < deadline, "{now:?}");
        thread::sleep(Duration::from_millis(5));
    };
    assert_eq!((stats.held, free), (3, RESERVED));
    wait_for_waiting(&server, 1);
    server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    drop(client);
}

// Arms receive 1 on a fresh connection, then checks `detach`, cancels it, arms receive 3, and closes the socket
// with token 4. With `hold`, the peer sends a byte and every buffer is held first, so both receives wait for
// buffers (an accepted connection is read only once bytes come). Returns what the handler saw.
fn end_a_receive(hold: bool) -> Vec<Seen> {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    if hold {
        client.write_all(b"x").unwrap();
        wait_in_socket(&server, sock, 1);
    }
    server.call(0, move |t, cx| {
        if hold {
            hold_all(t, cx);
        }
        cx.recv_vectored(sock, 1);
    });
    let waiting = usize::from(hold);
    wait_for_waiting(&server, waiting);
    let detached = server.call(0, move |_t, cx| {
        assert_eq!(cx.recv_waiting_since(sock).unwrap().is_some(), hold);
        match cx.detach(sock) {
            Err(corgio::DetachError::Retained(error)) => error.kind(),
            other => panic!("pending receive was not retained: {other:?}"),
        }
    });
    assert_eq!(detached, ErrorKind::ResourceBusy);
    let mut seen = Vec::new();
    server.call(0, move |_t, cx| cx.cancel_recv(sock, 2));
    seen.extend([server.next(), server.next()]);
    let canceled = server.call(0, move |_t, cx| {
        assert_eq!(cx.recv_waiting_since(sock).unwrap(), None);
        cx.buffer_stats()
    });
    assert_eq!((canceled.waiting, canceled.waiting_since), (0, None));
    server.call(0, move |_t, cx| cx.recv_vectored(sock, 3));
    wait_for_waiting(&server, waiting);
    server.call(0, move |_t, cx| {
        assert_eq!(cx.recv_waiting_since(sock).unwrap().is_some(), hold);
        cx.close(sock, 4);
        assert_eq!(
            cx.recv_waiting_since(sock).unwrap_err().kind(),
            ErrorKind::NotFound
        );
    });
    seen.extend([server.next(), server.next()]);
    let stats = server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.buffer_stats()
    });
    assert_eq!(stats.waiting, 0);
    assert_eq!(stats.waiting_since, None);
    drop(client);
    seen
}

/// Defects caught: `cancel_recv` or `close` of a receive waiting for buffers giving other completions, or in
/// another order, than for an armed receive, leaving it in the wait queue, or `detach` taking its socket.
#[test]
fn cancel_close_and_detach_of_a_waiting_receive_match_an_armed_one() {
    let waiting = end_a_receive(true);
    let armed = end_a_receive(false);
    assert_eq!(format!("{waiting:?}"), format!("{armed:?}"));
    let [first, second, third, fourth] = &waiting[..] else {
        panic!("{waiting:?}");
    };
    assert!(
        matches!(first, Seen::Recv(1, Err(e), false) if is_canceled(e)),
        "{first:?}"
    );
    assert!(matches!(second, Seen::Done(2, Ok(()))), "{second:?}");
    assert!(
        matches!(third, Seen::Recv(3, Err(e), false) if is_canceled(e)),
        "{third:?}"
    );
    assert!(matches!(fourth, Seen::Done(4, Ok(()))), "{fourth:?}");
}
