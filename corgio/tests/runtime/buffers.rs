//! Rules for buffers and sending: a buffer that is sending cannot be returned, each socket has one send, and two
//! different buffers can be borrowed at the same time. A handler panic surfaces through `join`.

use crate::common::*;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;

// The panic message.
fn message(payload: Box<dyn Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(text) => *text,
        Err(payload) => payload
            .downcast::<&str>()
            .map(|text| text.to_string())
            .unwrap_or_default(),
    }
}

// Waits for the runtime to end with the handler's panic and fetches its message. `join` waits on another thread.
// If no panic occurs and the runtime does not end, the test does not hang but fails with "join did not return"
// (⑥-2 A review P3-9).
fn join_panic(server: Server) -> String {
    let Server { runtime, seen } = server;
    let (joined, join) = mpsc::channel();
    thread::spawn(move || {
        let result = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
        let _ = joined.send(result.map_err(message));
    });
    let joined = join
        .recv_timeout(TIMEOUT)
        .expect("join did not return: the handler did not panic");
    drop(seen);
    joined.expect_err("the handler panic reaches join")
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
        cx.recv(closed, 2);
        send_bytes(t, cx, sock, b"one", 3);
    });
    let text = join_panic(server);
    assert!(text.contains("a send is already pending"), "{text}");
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
