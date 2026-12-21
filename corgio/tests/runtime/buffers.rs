//! Rules for buffers and sending: a buffer that is sending cannot be returned, each socket has one send, a send
//! of several buffers (`send_vectored`) writes them as one stream and reports a partial write as a count across
//! them, and two different buffers can be borrowed at the same time. A handler panic surfaces through `join`.
//! `BufferStats::in_use` counts every buffer that is not free.

use crate::common::*;
use corgio::{Buf, Context, Sock, MAX_SEND_BUFS};
use std::io::{self, Read, Write};
use std::thread;

// Waits for the runtime to end with the handler's panic and fetches its message ([`runtime_panic`]). The
// handler's reports are kept receivable until then, so the handler does not panic on a closed channel first.
fn join_panic(server: Server) -> String {
    let Server { runtime, seen } = server;
    let text = runtime_panic(runtime);
    drop(seen);
    text
}

#[test]
fn releasing_a_buffer_being_sent_panics_and_join_raises_it() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| {
        let mut buf = cx.alloc().unwrap();
        cx.spare(&mut buf)[..2].copy_from_slice(b"hi");
        buf.fill(2);
        cx.send(sock, &buf, 1);
        // The send may have finished on the spot, but `Sent` has not arrived yet.
        cx.release(buf);
    });
    let text = join_panic(server);
    assert!(text.contains("released while being sent"), "{text}");
}

#[test]
fn a_second_send_on_one_socket_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |t, cx| {
        send_bytes(t, cx, sock, b"one", 1);
        send_bytes(t, cx, sock, b"two", 2);
    });
    let text = join_panic(server);
    assert!(text.contains("a send is already pending"), "{text}");
}

/// Defect caught: a send on the same socket made before the previous send's `Sent` is delivered passes instead
/// of panicking. A receive on a dead number ends on the spot and is delivered before the first send's `Sent`; the
/// handler sends again on the same socket inside it.
#[test]
fn a_send_before_the_previous_sent_is_delivered_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    let (_closed_client, closed) = server.accept();
    server.post(0, move |_t, cx| cx.close(closed, 1));
    assert!(matches!(server.next(), Seen::Done(1, Ok(()))));
    server.post(0, move |t, cx| {
        t.react = Some(Box::new(move |cx, token, _data| {
            if token == 2 {
                let mut buf = cx.alloc().unwrap();
                cx.spare(&mut buf)[..3].copy_from_slice(b"two");
                buf.fill(3);
                cx.send(sock, &buf, 4);
            }
        }));
        cx.recv_vectored(closed, 2);
        send_bytes(t, cx, sock, b"one", 3);
    });
    let text = join_panic(server);
    assert!(text.contains("a send is already pending"), "{text}");
}

// Puts each of `bytes` into a new buffer and keeps the buffers in `t.held`.
fn hold_bytes(t: &mut Tester, cx: &mut Context<'_, Job>, bytes: &[&[u8]]) {
    for bytes in bytes {
        let mut buf = cx.alloc().expect("a free buffer");
        cx.spare(&mut buf)[..bytes.len()].copy_from_slice(bytes);
        buf.fill(bytes.len());
        t.held.push(buf);
    }
}

// After `Sent(Ok(n), None)` for a send of `bufs`: returns buffers sent whole and leaves what is left to send in
// `bufs` (the tail of the buffer the count ends in, then the buffers after it).
fn consume(cx: &mut Context<'_, Job>, bufs: &mut Vec<Buf>, mut n: usize) {
    let mut whole = 0;
    for buf in bufs.iter_mut() {
        if n < buf.len() {
            buf.advance(n);
            break;
        }
        n -= buf.len();
        whole += 1;
    }
    for buf in bufs.drain(..whole) {
        cx.release(buf);
    }
}

#[test]
fn send_vectored_writes_its_buffers_as_one_stream_in_order() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |t, cx| {
        hold_bytes(t, cx, &[b"hello", b"", b", vectored world"]);
        cx.send_vectored(sock, &t.held, None, 1);
    });
    assert!(matches!(server.next(), Seen::Sent(1, Ok(21))));
    let mut got = [0; 21];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"hello, vectored world");
    // Once `Sent` has arrived, every buffer of the send can be returned.
    server.call(0, |t, cx| {
        for buf in t.held.drain(..) {
            cx.release(buf);
        }
    });
    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Defect caught: a partial write of a send of several buffers is counted wrongly or leaves the parts at the
/// wrong place, so the rest the handler sends from the count loses, repeats, or reorders bytes.
///
/// The first send here is partial on every system: on Linux and macOS the socket takes only what fits in its
/// small send buffer, and everywhere a send writes at most one round's budget before it ends.
#[test]
fn send_vectored_reports_a_partial_write_and_the_rest_follows_from_the_count() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    // Shrinks the send buffer of the runtime's socket so that the socket takes less than one send. It detaches
    // the socket, shrinks the buffer, and attaches it again.
    let sock: Sock = server.call(0, move |_t, cx| {
        let stream = cx.detach(sock).unwrap();
        socket2::SockRef::from(&stream)
            .set_send_buffer_size(4096)
            .unwrap();
        cx.attach(stream).unwrap()
    });
    // The client does not read yet. `MAX_SEND_BUFS` buffers of the default size, each filled to its end.
    let expected = server.call(0, move |t, cx| {
        let mut expected = Vec::new();
        for _ in 0..MAX_SEND_BUFS {
            let mut buf = cx.alloc().expect("a free buffer");
            let len = {
                let mut spare = cx.spare(&mut buf);
                for byte in spare.iter_mut() {
                    *byte = (expected.len() % 251) as u8;
                    expected.push(*byte);
                }
                spare.len()
            };
            buf.fill(len);
            t.held.push(buf);
        }
        cx.send_vectored(sock, &t.held, None, 1);
        expected
    });
    let total = expected.len();
    let mut n = match server.next() {
        Seen::Sent(1, Ok(n)) => n,
        other => panic!("{other:?}"),
    };
    assert!(n < total, "the socket took all {total} bytes at once");

    // The client reads everything while the handler sends what is left, found from each count.
    let reader = thread::spawn(move || {
        let mut got = vec![0; total];
        client.read_exact(&mut got).unwrap();
        got
    });
    loop {
        let left = server.call(0, move |t, cx| {
            consume(cx, &mut t.held, n);
            if !t.held.is_empty() {
                cx.send_vectored(sock, &t.held, None, 1);
            }
            !t.held.is_empty()
        });
        if !left {
            break;
        }
        n = match server.next() {
            Seen::Sent(1, Ok(n)) => n,
            other => panic!("{other:?}"),
        };
    }
    assert!(reader.join().unwrap() == expected, "the bytes differ");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn vectored_send_returns_the_same_vector_across_short_writes() {
    let server = Server::with(
        corgio::Builder::new()
            .threads(1)
            .buffer_size(16 << 10)
            .read_size(32 << 10)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let (mut client, sock) = server.accept();
    let mut bytes: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    let original = bytes.as_ptr();
    let mut offset = 11;
    let expected = [b"header:".as_slice(), &bytes[offset..]].concat();
    server.call(0, |t, cx| hold_bytes(t, cx, &[b"head", b"", b"er:"]));
    let mut got = Vec::new();
    while got.len() < expected.len() {
        server.post(0, move |t, cx| {
            cx.send_vectored(sock, &t.held, Some((bytes, offset)), 42);
        });
        let Seen::Returned(42, Ok(n), returned) = server.next() else {
            panic!("expected the vector back with a write count");
        };
        assert!((1..=32 << 10).contains(&n));
        assert_eq!(returned.as_ptr(), original);
        assert_eq!(returned.len(), 100_000);
        assert!(returned
            .iter()
            .enumerate()
            .all(|(i, &b)| b == (i % 251) as u8));
        bytes = returned;
        let pool_bytes = 7usize.saturating_sub(got.len());
        offset += n.saturating_sub(pool_bytes);
        server.call(0, move |t, cx| consume(cx, &mut t.held, n.min(pool_bytes)));
        let start = got.len();
        got.resize(start + n, 0);
        client.read_exact(&mut got[start..]).unwrap();
    }
    assert_eq!(got, expected);
    assert_eq!(offset, bytes.len());
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn a_vector_needs_no_pool_buffer_and_survives_close_before_delivery() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |t, cx| {
        hold_all(t, cx);
        assert_eq!(cx.free_buffers(), 0);
        cx.send_vectored(sock, &[], Some((b"skipdata".to_vec(), 4)), 1);
        cx.close(sock, 2);
    });
    let Seen::Returned(1, Ok(4), bytes) = server.next() else {
        panic!("expected the queued send, not a cancellation");
    };
    assert_eq!(bytes, b"skipdata");
    expect_done(server.next(), 2).unwrap();
    let mut got = [0; 4];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"data");
    server.post(0, move |_, cx| {
        cx.send_vectored(sock, &[], Some((bytes, 0)), 3)
    });
    let Seen::Returned(3, Err(error), bytes) = server.next() else {
        panic!("expected a failed send on a dead socket");
    };
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert_eq!(bytes, b"skipdata");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn a_borrowed_prefix_rejects_the_whole_send_and_returns_the_vector() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |_, cx| {
        let buffers = cx.buffers();
        let mut buf = buffers.alloc().unwrap();
        let mut out = buffers.spare(&mut buf);
        out[0] = b'x';
        buf.fill(1);
        cx.send_vectored(
            sock,
            std::slice::from_ref(&buf),
            Some((b"tail".to_vec(), 0)),
            1,
        );
        drop(out);
        cx.release(buf);
        cx.send_static(sock, b"ok", 2);
    });
    let Seen::Returned(1, Err(error), bytes) = server.next() else {
        panic!("expected a rejected send");
    };
    assert_eq!(error.kind(), io::ErrorKind::ResourceBusy);
    assert_eq!(bytes, b"tail");
    assert!(matches!(server.next(), Seen::Sent(2, Ok(2))));
    let mut got = [0; 2];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"ok");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn an_offset_past_the_vector_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_, cx| {
        cx.send_vectored(sock, &[], Some((vec![1], 2)), 1)
    });
    assert!(join_panic(server).contains("offset past the end"));
}

#[test]
fn the_vector_counts_toward_the_part_limit() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |t, cx| {
        for _ in 0..MAX_SEND_BUFS {
            hold_bytes(t, cx, &[b"x"]);
        }
        cx.send_vectored(sock, &t.held, Some((vec![1], 0)), 1);
    });
    assert!(join_panic(server).contains("at most"));
}

#[test]
fn send_vectored_with_no_buffers_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.send_vectored(sock, &[], None, 1));
    let text = join_panic(server);
    assert!(text.contains("at least one buffer"), "{text}");
}

#[test]
fn send_vectored_with_more_than_max_send_bufs_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |t, cx| {
        for _ in 0..=MAX_SEND_BUFS {
            hold_bytes(t, cx, &[b"x"]);
        }
        cx.send_vectored(sock, &t.held, None, 1);
    });
    let text = join_panic(server);
    assert!(
        text.contains(&format!("at most {MAX_SEND_BUFS} buffers")),
        "{text}"
    );
}

#[test]
fn a_send_while_a_send_vectored_is_pending_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |t, cx| {
        hold_bytes(t, cx, &[b"one", b"two"]);
        cx.send_vectored(sock, &t.held, None, 1);
        send_bytes(t, cx, sock, b"three", 2);
    });
    let text = join_panic(server);
    assert!(text.contains("a send is already pending"), "{text}");
}

#[test]
fn releasing_a_buffer_of_a_send_vectored_before_sent_panics() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |t, cx| {
        hold_bytes(t, cx, &[b"one", b"two"]);
        cx.send_vectored(sock, &t.held, None, 1);
        // The send may have finished on the spot, but `Sent` has not arrived yet. The second buffer is sending
        // too.
        let second = t.held.pop().unwrap();
        cx.release(second);
    });
    let text = join_panic(server);
    assert!(text.contains("released while being sent"), "{text}");
}

#[test]
fn a_plain_handler_panic_reaches_join() {
    let server = Server::start(2);
    server.post(1, |_t, _cx| panic!("boom from the handler"));
    let text = join_panic(server);
    assert_eq!(text, "boom from the handler");
}

#[test]
fn bytes_of_one_buffer_and_spare_of_another_can_be_held_together() {
    let server = Server::start(1);
    let copied = server.call(0, |_t, cx| {
        let mut source = cx.alloc().unwrap();
        cx.spare(&mut source)[..5].copy_from_slice(b"hello");
        source.fill(5);
        let mut target = cx.alloc().unwrap();
        {
            // Copies into the empty space of a new buffer while holding the received buffer's bytes.
            let bytes = cx.bytes(&source);
            let mut spare = cx.spare(&mut target);
            spare[..bytes.len()].copy_from_slice(&bytes);
        }
        target.fill(5);
        let copied = cx.bytes(&target).to_vec();
        // The same holds through the handle used outside callbacks.
        let buffers = cx.buffers();
        let free = buffers.free();
        {
            let bytes = buffers.bytes(&target);
            let mut spare = buffers.spare(&mut source);
            spare[..1].copy_from_slice(&bytes[..1]);
        }
        source.fill(1);
        assert_eq!(&*buffers.bytes(&source), b"helloh");
        buffers.release(source);
        cx.release(target);
        assert_eq!(cx.free_buffers(), free + 2);
        copied
    });
    assert_eq!(copied, b"hello");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

#[test]
fn borrowing_the_same_buffer_twice_panics() {
    let server = Server::start(1);
    server.post(0, |_t, cx| {
        let mut buf = cx.alloc().unwrap();
        let buffers = cx.buffers();
        let _spare = buffers.spare(&mut buf);
        let _bytes = buffers.bytes(&buf);
    });
    let text = join_panic(server);
    assert!(text.contains("borrow"), "{text}");
}

/// Review P2. The defect it catches: the runtime reuses a buffer that was returned while a borrow was held, so a
/// live borrow and a write overlap.
#[test]
fn releasing_a_borrowed_buffer_panics() {
    let server = Server::start(1);
    server.post(0, |_t, cx| {
        let mut buf = cx.alloc().unwrap();
        buf.fill(1);
        let buffers = cx.buffers().clone();
        let _bytes = buffers.bytes(&buf);
        buffers.release(buf);
    });
    let text = join_panic(server);
    assert!(text.contains("released while borrowed"), "{text}");
}

#[test]
fn returned_buffers_stay_warm_and_reuse_does_not_count_them_twice() {
    let server = Server::start(1);
    server.call(0, |_t, cx| {
        let initial = cx.buffer_stats();
        assert_eq!(initial.warm, 0);
        assert_eq!(initial.keep, initial.limit);
        let buf = cx.alloc().unwrap();
        let taken = cx.buffer_stats();
        assert_eq!((taken.in_use, taken.warm), (1, 1));
        cx.release(buf);
        let returned = cx.buffer_stats();
        assert_eq!((returned.in_use, returned.warm), (0, 1));
        assert_eq!(returned.returned, initial.returned + 1);
        let again = cx.alloc().unwrap();
        let reused = cx.buffer_stats();
        assert_eq!((reused.in_use, reused.warm), (taken.in_use, taken.warm));
        assert_eq!(reused.returned, returned.returned);
        cx.buffers().release(again);
        assert_eq!(cx.buffer_stats().returned, initial.returned + 2);
    });
    server.runtime.stop();
    server.runtime.join().unwrap();
}

/// Defect caught: `in_use` misses buffers taken with `alloc`, buffers handed out by a receive, or buffers dropped
/// without `release`.
#[test]
fn in_use_counts_every_buffer_that_is_not_free() {
    let server = Server::start(1);
    let in_use = |server: &Server| server.call(0, |_t, cx| cx.buffer_stats().in_use);
    assert_eq!(in_use(&server), 0);

    server.call(0, |t, cx| t.held.push(cx.alloc().unwrap()));
    assert_eq!(in_use(&server), 1);
    server.call(0, |t, cx| cx.release(t.held.pop().unwrap()));
    assert_eq!(in_use(&server), 0);

    // The handler keeps the received buffers of token 1 in `held`.
    let (mut client, sock) = server.accept();
    server.call(0, move |t, cx| {
        t.keep = Some(1);
        cx.recv(sock, 1);
    });
    client.write_all(b"x").unwrap();
    assert!(matches!(server.next(), Seen::Recv(1, Ok(Some(_)), _)));
    assert_eq!(in_use(&server), 1);
    server.call(0, |t, cx| cx.release(t.held.pop().unwrap()));
    assert_eq!(in_use(&server), 0);

    // Dropped without `release`.
    server.call(0, |_t, cx| {
        let _ = cx.alloc().unwrap();
    });
    assert_eq!(in_use(&server), 1);

    assert_eq!(server.call(0, |_t, cx| cx.buffer_stats().returned), 2);
    server.runtime.stop();
    server.runtime.join().unwrap();
}

// Defect caught: a fixed message that cannot go out while every buffer is taken (a goodbye or an error packet
// to a connection the thread is dropping because it is out of buffers), or that goes out wrong.
#[test]
fn send_static_needs_no_free_buffer() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |t, cx| {
        hold_all(t, cx);
        assert_eq!(cx.free_buffers(), 0);
        cx.send_static(sock, b"goodbye", 7);
    });
    match server.next() {
        Seen::Sent(7, Ok(7)) => {}
        other => panic!("expected Sent(7, Ok(7)), got {other:?}"),
    }
    let mut got = [0; 7];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"goodbye");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

// Defect caught: a static send on a dead number that panics or never ends, instead of ending with `NotFound`.
#[test]
fn send_static_on_a_dead_number_ends_with_not_found() {
    let server = Server::start(1);
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| {
        cx.close(sock, 1);
        cx.send_static(sock, b"late", 2);
    });
    // Completions arrive in the order the requests were made.
    expect_done(server.next(), 1).unwrap();
    match server.next() {
        Seen::Sent(2, Err(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
        other => panic!("expected Sent(2, Err(NotFound)), got {other:?}"),
    }
    server.runtime.stop();
    server.runtime.join().unwrap();
}

// Defect caught: `truncate` that leaves the cut bytes in the used range, or that does not give their space back
// to `spare`.
#[test]
fn truncate_sends_only_the_front_and_frees_the_back() {
    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    server.post(0, move |t, cx| {
        let mut buf = cx.alloc().unwrap();
        cx.spare(&mut buf)[..8].copy_from_slice(b"frontcut");
        buf.fill(8);
        buf.truncate(5);
        assert_eq!(&*cx.bytes(&buf), b"front");
        assert_eq!(
            cx.spare(&mut buf)[..3],
            *b"cut",
            "the cut bytes are spare space again"
        );
        cx.spare(&mut buf)[..1].copy_from_slice(b"!");
        buf.fill(1);
        cx.send(sock, &buf, 3);
        t.sending.push((3, buf));
    });
    match server.next() {
        Seen::Sent(3, Ok(6)) => {}
        other => panic!("expected Sent(3, Ok(6)), got {other:?}"),
    }
    let mut got = [0; 6];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"front!");
    server.runtime.stop();
    server.runtime.join().unwrap();
}

// Defect caught: `truncate` past the used range that lengthens it, so bytes never written would be sent.
#[test]
fn truncate_past_the_used_range_panics() {
    let server = Server::start(1);
    server.post(0, |_t, cx| {
        let mut buf = cx.alloc().unwrap();
        buf.fill(2);
        buf.advance(1);
        buf.truncate(2);
    });
    let text = join_panic(server);
    assert!(
        text.contains("truncate past the end of the buffer"),
        "{text}"
    );
}

/// Catches bytes on their way out that the handler can still change: cutting a sending buffer back with
/// `truncate` and writing into its empty space before `Sent` arrived would change what the peer receives.
#[test]
fn the_bytes_being_sent_are_not_empty_space() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Server::with(corgio::Builder::new().threads(1));
    // The connection is not established yet when the send is made, so the send waits and the buffer is still
    // sending when the handler writes into it.
    let (room, after) = server.call(0, move |t, cx| {
        let sock = cx.connect(addr, 1);
        let mut buf = cx.alloc().unwrap();
        cx.spare(&mut buf)[..5].copy_from_slice(b"hello");
        buf.fill(5);
        cx.send(sock, &buf, 2);
        buf.truncate(0);
        let room = cx.spare(&mut buf).len();
        // Space after the bytes being sent is still empty space.
        buf.fill(5);
        let after = cx.spare(&mut buf).len();
        t.sending.push((2, buf));
        (room, after)
    });
    assert_eq!(room, 0, "the bytes being sent were offered as empty space");
    assert!(after > 0);

    let (mut peer, _) = listener.accept().unwrap();
    loop {
        match server.next() {
            Seen::Sent(2, Ok(5)) => break,
            Seen::Done(1, Ok(())) => {}
            other => panic!("unexpected: {other:?}"),
        }
    }
    let mut got = [0; 5];
    peer.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"hello");
}

/// Catches a send that starts while the empty space of its buffer is borrowed (`Buffers::spare`): bytes written
/// through that borrow after the send was made went out in place of those it was given (on a socket that cannot
/// be written yet, as here), or the write panicked on the borrow (on one that can).
#[test]
fn a_send_of_a_buffer_whose_space_is_borrowed_ends_with_resource_busy() {
    let server = Server::start(1);
    let addr = server.addr();
    server.call(0, move |t, cx| {
        // Not connected yet, so not writable: the send would wait for the write event.
        let sock = cx.connect(addr, 7);
        let buffers = cx.buffers();
        let mut buf = buffers.alloc().expect("a free buffer");
        let mut out = buffers.spare(&mut buf);
        out[..3].copy_from_slice(b"abc");
        buf.fill(3);
        cx.send(sock, &buf, 8);
        out[..3].copy_from_slice(b"xyz");
        drop(out);
        t.sending.push((8, buf));
    });
    loop {
        match server.next() {
            Seen::Sent(8, result) => {
                assert_eq!(
                    result.map_err(|error| error.kind()),
                    Err(io::ErrorKind::ResourceBusy)
                );
                break;
            }
            Seen::Accepted(_) | Seen::Done(7, _) => {}
            other => panic!("{other:?}"),
        }
    }
    server.runtime.stop();
    server.runtime.join().unwrap();
}
