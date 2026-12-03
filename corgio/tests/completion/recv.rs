//! 받기: 버퍼가 모자라 끝난 받기는 다시 걸면 새 데이터 없이도 받고, 상대가 보내기를 끝내면 데이터 뒤에 꼭
//! EOF가 오며, 리셋은 오류로 끝난다. 한 번 받기와 받기 취소.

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

    // 버퍼를 모두 쥔 채 받기를 걸면 버퍼 부족으로 끝난다.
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

    // 버퍼를 돌려준 뒤 다시 걸면, 그사이 새로 온 것이 없어도 남은 데이터를 받는다.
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
    // 닫을 때 FIN 대신 RST를 보낸다.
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

    // 걸린 받기가 없으면 취소 요청이 NotFound로 끝난다.
    server.post(0, move |_t, cx| cx.cancel_recv(sock, 2));
    let error = expect_done(server.next(), 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotFound);

    // 걸린 받기는 취소로 끝나고, 그 뒤에 취소 요청이 끝난다.
    server.post(0, move |_t, cx| {
        cx.recv(sock, 3);
        cx.cancel_recv(sock, 4);
    });
    match server.next() {
        Seen::Recv(3, Err(error), false) => assert!(is_canceled(&error), "{error}"),
        other => panic!("{other:?}"),
    }
    expect_done(server.next(), 4).unwrap();

    // 취소한 뒤에 다시 걸면 그사이 온 데이터를 받는다.
    client.write_all(b"b").unwrap();
    server.post(0, move |_t, cx| cx.recv(sock, 5));
    match server.next() {
        Seen::Recv(5, Ok(Some(bytes)), true) => assert_eq!(bytes, b"b"),
        other => panic!("{other:?}"),
    }
}
