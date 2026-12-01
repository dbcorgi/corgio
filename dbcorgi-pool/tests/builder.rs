//! 설정: 기본값, 잘못된 값, 핸들러를 만드는 함수가 불리는 방식.

use dbcorgi_pool::mio::net::UdpSocket;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::collections::HashSet;
use std::io::ErrorKind;
use std::sync::mpsc;
use std::thread::{self, ThreadId};
use std::time::Duration;

struct Idle;

impl Handler for Idle {
    type Message = ();

    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}
}

#[test]
fn zero_values_are_rejected() {
    for builder in [
        Builder::new().threads(0),
        Builder::new().threads(1).event_capacity(0),
        Builder::new().threads(1).turn_budget(0),
    ] {
        let error = builder.start(|_cx| Idle).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
}

#[test]
fn bind_failure_is_returned_from_start() {
    // 이미 쓰이고 있는 주소에는 묶을 수 없다. 오류를 돌려줄 때 스레드는 남아 있지 않다.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let result = Builder::new()
        .threads(2)
        .listen(taken.local_addr().unwrap())
        .start(|_cx| Idle);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::AddrInUse);
}

#[test]
fn defaults_and_factory_calls() {
    // 함수가 불린 스레드, 그때의 스레드 번호·스레드 수·차례 예산.
    let (seen, reports) = mpsc::channel::<(ThreadId, usize, usize, usize)>();
    let runtime = Builder::default()
        .start(move |cx| {
            seen.send((
                thread::current().id(),
                cx.thread(),
                cx.threads(),
                cx.turn_budget(),
            ))
            .unwrap();
            Idle
        })
        .unwrap();

    let threads = thread::available_parallelism().unwrap().get();
    assert_eq!(runtime.handle().threads(), threads);
    assert!(runtime.local_addrs().is_empty());

    let mut calls: Vec<_> = (0..threads)
        .map(|_| reports.recv_timeout(Duration::from_secs(10)).unwrap())
        .collect();
    calls.sort_unstable_by_key(|call| call.1);
    for (index, (_, thread, total, turn_budget)) in calls.iter().enumerate() {
        assert_eq!((*thread, *total, *turn_budget), (index, threads, 64 * 1024));
    }
    // 스레드마다 한 번씩, 저마다 다른 스레드에서, 시작한 스레드가 아닌 곳에서 불렸다.
    let ids: HashSet<ThreadId> = calls.iter().map(|call| call.0).collect();
    assert!(!ids.contains(&thread::current().id()));
    assert_eq!(ids.len(), threads);

    runtime.stop();
    runtime.join().unwrap();
    assert!(
        reports.try_recv().is_err(),
        "the factory was called more than once per thread"
    );
}

// 받은 데이터그램을 보낸 쪽에 돌려보내는 핸들러. 소켓은 핸들러를 만들 때 등록한 것이다.
struct UdpEcho {
    id: Id,
    socket: UdpSocket,
}

impl Handler for UdpEcho {
    type Message = ();

    fn ready(&mut self, _cx: &mut Context<'_, ()>, id: Id, _ready: Ready) {
        assert_eq!(id, self.id);
        let mut buf = [0; 64];
        loop {
            match self.socket.recv_from(&mut buf) {
                Ok((len, from)) => assert_eq!(self.socket.send_to(&buf[..len], from).unwrap(), len),
                Err(e) if e.kind() == ErrorKind::WouldBlock => return,
                Err(e) => panic!("recv_from: {e}"),
            }
        }
    }
}

#[test]
fn factory_can_register_sources() {
    let (addr, addrs) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            addr.send(socket.local_addr().unwrap()).unwrap();
            let id = cx.register(&mut socket, Interest::READABLE).unwrap();
            UdpEcho { id, socket }
        })
        .unwrap();
    let server = addrs.recv_timeout(Duration::from_secs(10)).unwrap();

    let client = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client.send_to(b"hello", server).unwrap();
    let mut reply = [0; 64];
    let (len, from) = client.recv_from(&mut reply).unwrap();
    assert_eq!((&reply[..len], from), (&b"hello"[..], server));

    runtime.stop();
    runtime.join().unwrap();
}
