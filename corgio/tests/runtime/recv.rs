//! Receiving: a receive that ended for lack of buffers receives when re-armed even without new data, EOF always
//! comes after the data once the peer finishes sending, and a reset ends with an error. One-shot receive and
//! receive cancellation.

use crate::common::*;
use std::io::{ErrorKind, Write};
use std::net::Shutdown;
use std::thread;
use std::time::Duration;

#[test]
fn a_receive_rearmed_after_enobufs_reads_without_new_data() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"data").unwrap();
    thread::sleep(Duration::from_millis(50));

    // Arming a receive while holding every buffer ends it for lack of buffers.
    server.post(0, move |t, cx| {
        while let Some(buf) = cx.alloc() {
            t.held.push(buf);
        }
        assert_eq!(cx.free_buffers(), 0);
        cx.recv(sock, 1);
    });
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_no_buffers(&error), "{error}"),
        other => panic!("{other:?}"),
    }

    // Re-arming after returning the buffers receives the remaining data even if nothing new arrived meanwhile.
    server.post(0, move |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.recv(sock, 2);
    });
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), true) => assert_eq!(bytes, b"data"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn data_followed_by_a_shutdown_ends_with_eof() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    client.write_all(b"hello").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 1));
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
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    let (_bytes, last) = server.drain_recv(1);
    assert!(last.is_err(), "{last:?}");
}

#[test]
fn a_single_receive_ends_with_its_buffer_and_a_receive_can_be_canceled() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.recv_once(sock, 1));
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
        cx.recv(sock, 3);
        cx.cancel_recv(sock, 4);
    });
    match server.next() {
        Seen::Recv(3, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 4).unwrap();

    // Re-arming after the cancel receives the data that arrived meanwhile.
    client.write_all(b"b").unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 5));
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
    server.post(0, move |_t, cx| cx.recv(sock, 1));
    thread::sleep(Duration::from_millis(50));
    server.post(0, move |_t, cx| {
        cx.cancel_recv(sock, 2);
        cx.recv(sock, 3);
    });
    match server.next() {
        Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 2).unwrap();
    let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
    let sent = data.clone();
    let writer = thread::spawn(move || {
        client.write_all(&sent).unwrap();
        client
    });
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
            }
            Seen::Recv(t, Ok(Some(bytes)), true) if t == current => {
                assert!(old.is_none(), "the new receive overtook the canceled one");
                got.extend_from_slice(&bytes);
                if cancel.is_none() && cycles < CYCLES {
                    cycles += 1;
                    let (canceled, next, done) = (current, current + 2, current + 1);
                    server.post(0, move |_t, cx| {
                        cx.cancel_recv(sock, done);
                        cx.recv(sock, next);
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
                cx.recv(sock, current);
            }
        }));
        cx.recv(sock, 1);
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
        cx.recv(x, 1);
        cx.recv(y, 2);
        let mut fired = false;
        t.react = Some(Box::new(move |cx, token, data| {
            if token == 1 && data && !fired {
                fired = true;
                cx.cancel_recv(y, 10);
                cx.recv(y, 3);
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

/// Defect caught: the handler holds every received buffer and the shared pool is exhausted, but the receive is
/// silently deferred and the handler waits forever. An exhausted shared pool gives `ENOBUFS`.
#[test]
fn receiving_until_the_pool_is_empty_ends_with_enobufs() {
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
        cx.recv(sock, 1);
    });
    let writer = thread::spawn(move || {
        let _ = client.write_all(&vec![7; 4 << 20]);
        client
    });
    loop {
        match server.next() {
            Seen::Recv(1, Ok(Some(_)), true) => {}
            Seen::Recv(1, Err(error), false) => {
                assert!(is_no_buffers(&error), "{error}");
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    let free = server.call(0, |t, cx| {
        t.keep = None;
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
        cx.free_buffers()
    });
    assert_eq!(free, 64);
    drop(writer);
}

/// Defect caught: with the shared pool exhausted, the `ENOBUFS` of a receive armed right after a `cancel_recv`
/// overtakes the cancelled receive's `ECANCELED` and the cancel's `Done`.
#[test]
fn enobufs_of_a_rearmed_receive_comes_after_the_cancel() {
    let server = Server::with(
        corgio::Builder::new()
            .threads(1)
            .buffer_memory(64 * 16 * 1024)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (client, sock) = server.accept();
    server.call(0, move |t, cx| {
        while let Some(buf) = cx.alloc() {
            t.held.push(buf);
        }
        cx.recv(sock, 1);
        cx.cancel_recv(sock, 2);
        cx.recv(sock, 3);
    });
    let mut order = Vec::new();
    while order.len() < 3 {
        match server.next() {
            Seen::Recv(1, Err(error), false) => {
                assert!(is_canceled(&error), "{error}");
                order.push(1);
            }
            Seen::Done(2, Ok(())) => order.push(2),
            Seen::Recv(3, Err(error), false) => {
                assert!(is_no_buffers(&error), "{error}");
                order.push(3);
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(order, [1, 2, 3]);
    server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    drop(client);
}
