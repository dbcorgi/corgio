//! 연결 맺기: 맺어지면 `Done(Ok)`, 거절되면 `Done(Err)`이고, 그 자리에서 실패한 연결은 처음부터 죽은 번호다.

use crate::common::*;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpListener;

#[test]
fn a_connection_is_made_and_carries_bytes_both_ways() {
    let server = Server::start(1);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let sock = server.call(0, move |_t, cx| cx.connect(addr, 1));
    expect_done(server.next(), 1).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(TIMEOUT)).unwrap();
    assert_eq!(
        server.call(0, move |_t, cx| cx.peer_addr(sock).unwrap()),
        addr
    );

    server.post(0, move |t, cx| {
        cx.recv(sock, 2);
        send_bytes(t, cx, sock, b"ping", 3);
    });
    assert!(matches!(server.next(), Seen::Sent(3, Ok(4))));
    let mut got = [0; 4];
    peer.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"ping");
    peer.write_all(b"pong").unwrap();
    match server.next() {
        Seen::Recv(2, Ok(Some(bytes)), true) => assert_eq!(bytes, b"pong"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_refused_connection_ends_with_an_error_and_its_sock_is_closed_by_the_handler() {
    let server = Server::start(1);
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let sock = server.call(0, move |_t, cx| cx.connect(addr, 1));
    let error = expect_done(server.next(), 1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConnectionRefused, "{error}");
    // 맺지 못한 소켓도 살아 있는 번호다. 핸들러가 닫는다.
    server.post(0, move |_t, cx| cx.close(sock, 2));
    expect_done(server.next(), 2).unwrap();
}

// 브로드캐스트 주소로는 그 자리에서 연결하지 못한다(Linux는 ENETUNREACH나 EACCES, macOS는 EAFNOSUPPORT).
// Windows에서 어떻게 되는지는 확인하지 못했다.
//
// poll 전용: poll 길은 `connect(2)`를 그 자리에서 불러 실패를 곧바로 안다. io_uring 길은 소켓만 그 자리에서
// 만들고 맺기는 링에서 하므로, 이 실패는 살아 있는 번호의 `Done(Err)`로 온다.
#[test]
#[cfg(unix)]
fn a_connection_that_fails_at_once_returns_a_dead_sock() {
    let server = Server::with_poll(
        corgio::Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap()),
    );
    let addr = "255.255.255.255:80".parse().unwrap();
    let kind = server.call(0, move |_t, cx| {
        let sock = cx.connect(addr, 1);
        cx.peer_addr(sock).unwrap_err().kind()
    });
    assert_eq!(kind, ErrorKind::NotFound);
    expect_done(server.next(), 1).unwrap_err();
}
