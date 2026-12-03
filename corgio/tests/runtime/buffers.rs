//! 버퍼와 보내기의 규칙: 보내는 중인 버퍼는 돌려줄 수 없고, 소켓마다 보내기는 하나이며, 서로 다른 두 버퍼는
//! 함께 빌릴 수 있다. 핸들러의 패닉은 `join`으로 올라온다.

use crate::common::*;
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};

// 패닉의 문구.
fn message(payload: Box<dyn Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(text) => *text,
        Err(payload) => payload
            .downcast::<&str>()
            .map(|text| text.to_string())
            .unwrap_or_default(),
    }
}

// 런타임이 핸들러의 패닉으로 끝나기를 기다려 그 문구를 받아 온다.
fn join_panic(server: Server) -> String {
    let Server { runtime, seen } = server;
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    drop(seen);
    message(joined.expect_err("the handler panic reaches join"))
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
        // 보내기는 그 자리에서 끝났을 수 있지만 `Sent`를 받기 전이다.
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
            // 받은 버퍼의 바이트를 쥔 채 새 버퍼의 빈 곳에 복사한다.
            let bytes = cx.bytes(&source);
            let mut spare = cx.spare(&mut target);
            spare[..bytes.len()].copy_from_slice(&bytes);
        }
        target.fill(5);
        let copied = cx.bytes(&target).to_vec();
        // 콜백 밖 손잡이로도 같다.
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
