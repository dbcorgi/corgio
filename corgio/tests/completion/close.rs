//! 닫기와 죽은 번호. 닫기는 걸린 요청을 취소한 뒤에 끝나고, 닫은 번호로 한 요청은 패닉하지 않고
//! `NotFound`로 끝나며, 같은 fd 번호를 새 연결이 받아도 옛 번호의 쓰기는 새 연결로 나가지 않는다.

use crate::common::*;
use std::io::{ErrorKind, Read};
use std::time::Duration;

const CHUNK: usize = 64 * 1024;

#[test]
fn a_write_to_a_closed_sock_does_not_reach_the_connection_that_reuses_its_fd() {
    let server = Server::start(1);
    let (_old_client, old) = server.accept();
    server.post(0, move |_t, cx| cx.close(old, 1));
    expect_done(server.next(), 1).unwrap();

    // 닫은 fd 번호는 다음 연결이 받기 쉽다. 받았든 아니든 옛 번호는 새 연결을 가리키지 않는다.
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

    // 새 번호의 쓰기는 새 연결로 간다.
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
    // 클라이언트는 읽지 않는다. 쓰기가 막힐 때까지 보낸다.
    let (_client, sock) = server.accept();
    server.post(0, move |_t, cx| cx.recv(sock, 10));
    let chunk = vec![7; CHUNK];
    let mut sent = 0;
    loop {
        let bytes = chunk.clone();
        server.post(0, move |t, cx| send_bytes(t, cx, sock, &bytes, 20));
        match server.quiet(Duration::from_millis(300)) {
            Some(Seen::Sent(20, Ok(n))) => sent += n,
            None => break,
            other => panic!("{other:?}"),
        }
        assert!(sent < 1 << 30, "the send never blocked");
    }

    // 걸린 받기와 보내기가 취소된 뒤에 닫기가 끝난다.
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

    // 늦은 취소를 받은 뒤 같은 번호로 다시 닫거나 보내도 패닉하지 않고 NotFound다.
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
        cx.recv(sock, 2);
        cx.recv_once(sock, 3);
        cx.cancel_recv(sock, 4);
        cx.shutdown_write(sock, 5);
        // 죽은 번호의 보내기는 버퍼를 보내는 중으로 만들지 않는다. 곧바로 돌려줄 수 있다.
        let buf = cx.alloc().unwrap();
        cx.send(sock, &buf, 6);
        cx.release(buf);
        [
            cx.peer_addr(sock).unwrap_err().kind(),
            cx.local_addr(sock).unwrap_err().kind(),
            cx.detach(sock).unwrap_err().kind(),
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
