//! 닫기와 죽은 번호. 닫기는 걸린 요청을 취소한 뒤에 끝나고, 닫은 번호로 한 요청은 패닉하지 않고
//! `NotFound`로 끝나며, 같은 fd 번호를 새 연결이 받아도 옛 번호의 쓰기는 새 연결로 나가지 않고, 이벤트를
//! 받아 둔 소켓을 그 바퀴에 닫으면 그 소켓은 더 읽히지 않는다.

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
    let mut sent = 0;
    loop {
        // 버퍼 하나를 빈 곳 끝까지 채워 보낸다. 버퍼 크기 설정과 상관없이 버퍼 하나가 가득 찬다.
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

// 닫는 소켓의 닫기 토큰.
const VICTIM_CLOSED: u64 = 100;

enum Ask {
    // 다음에 받는 연결의 자리에서 1번 연결을 닫아라.
    Arm,
    // 이만큼 스레드를 붙들어라.
    Hold(Duration),
}

// 받은 연결에 연속 받기를 걸고(토큰은 받은 순서) 본 것을 알리는 핸들러. `Arm`을 받은 뒤에는 다음 연결을 받는
// 자리에서 1번 연결을 닫는다. 연결을 받는 일은 그 바퀴의 이벤트를 소켓에 적은 뒤, 받기를 읽기 전에 돈다.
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
                cx.recv(sock, self.socks.len() as u64);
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
            Completion::Sent(result) => Seen::Sent(token, result),
            Completion::Done(result) => Seen::Done(token, result),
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

// 옛 준비 방식 테스트(`tests/stale_id.rs`의 `event_already_fetched_for_a_closed_id_is_dropped`)에서 옮겼다.
// 한 바퀴의 Poll이 두 연결의 읽기 이벤트를 함께 받고, 같은 바퀴에서 받기를 읽기 전에 한쪽을 닫는다. 닫힌 쪽의
// 받기는 취소로만 끝나고, 이미 받아 둔 이벤트로 읽히지 않는다.
//
// poll 전용: 「한 바퀴에서 수락이 읽기보다 먼저」라는 poll 루프의 순서에 기댄다. io_uring 길은 커널이 완료를
// 낸 순서대로 전하므로, 닫기 전에 이미 받은 데이터가 수락보다 먼저 전해질 수 있다.
#[test]
fn event_already_fetched_for_a_closed_sock_is_dropped() {
    let (seen, seen_rx) = mpsc::channel();
    let runtime = corgio::Builder::new()
        .io(corgio::Io::Poll)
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

    // 스레드가 붙들려 있는 동안 두 연결에 데이터를 넣고 셋째 연결을 맺는다. 다음 바퀴의 Poll이 셋을 함께 받는다.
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
