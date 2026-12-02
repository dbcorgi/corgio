//! 한가한 연결은 스레드를 깨우지 않는다. 주고받을 것이 없는 연결의 핸들러가 거듭 불리면 스레드가 헛돈다.
//!
//! Linux와 macOS에서는 준비 이벤트가 상태가 바뀔 때만 온다. Windows에서는 소켓의 어느 연산이든
//! `WouldBlock`을 돌려주면 `mio`가 그 소켓에 등록된 방향을 모두 다시 켜고, 다시 켠 방향이 준비돼 있으면
//! 이벤트가 또 온다(`Handler`의 "에지 트리거"). 그래서 읽기와 쓰기를 함께 등록해 두고 쓰기 이벤트에도 읽어
//! 보는 핸들러는 Windows에서 끝없이 불린다. 이 테스트의 핸들러는 문서가 적은 규칙을 지킨다: `WouldBlock`을
//! 받은 방향은 그 방향의 이벤트가 올 때까지 다시 해 보지 않는다.

mod common;

use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Builder, Context, Handler, Id, Ready};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

// 연결이 한가한 채로 두는 시간.
const IDLE: Duration = Duration::from_millis(300);
// 그동안 핸들러가 불려도 되는 횟수의 상한. 이유 없는 이벤트 한두 번은 약속에 어긋나지 않는다. 헛도는
// 핸들러는 이 시간에 수천 번 불린다.
const IDLE_CALLS: usize = 4;

struct Conn {
    id: Id,
    stream: TcpStream,
    // 읽기를 해 볼 만한가. `WouldBlock`을 받으면 내리고, 읽기 이벤트가 오면 올린다.
    readable: bool,
}

// 받은 것을 돌려보내는 핸들러. 테스트의 메시지는 작아서 쓰기는 막히지 않는다.
struct Echo {
    interest: Interest,
    calls: Arc<AtomicUsize>,
    conns: Vec<Conn>,
}

impl Handler for Echo {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx.register(&mut stream, self.interest).unwrap();
        let readable = true;
        self.conns.push(Conn {
            id,
            stream,
            readable,
        });
    }

    fn ready(&mut self, _cx: &mut Context<'_, ()>, id: Id, ready: Ready) {
        self.calls.fetch_add(1, Relaxed);
        let conn = self.conns.iter_mut().find(|conn| conn.id == id).unwrap();
        conn.readable |= ready.is_readable();
        let mut buf = [0; 64];
        while conn.readable {
            match conn.stream.read(&mut buf) {
                // 상대가 닫았다. 테스트가 끝났으니 더 읽지 않는다.
                Ok(0) => conn.readable = false,
                Ok(n) => assert_eq!(conn.stream.write(&buf[..n]).unwrap(), n),
                Err(e) if e.kind() == ErrorKind::WouldBlock => conn.readable = false,
                Err(e) => panic!("read: {e}"),
            }
        }
    }
}

// 연결 하나로 한 번 왕복한 뒤, 한가한 동안 핸들러가 불린 횟수를 돌려준다. 그 뒤에도 이벤트가 제대로
// 오는지 한 번 더 왕복해 본다.
fn idle_calls(interest: Interest) -> usize {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Echo {
            interest,
            calls: Arc::clone(&counter),
            conns: Vec::new(),
        })
        .unwrap();
    let mut client = common::connect(runtime.local_addrs()[0]);
    let mut exchange = |message: &[u8; 4]| {
        client.write_all(message).unwrap();
        let mut reply = [0; 4];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, message);
    };

    exchange(b"ping");
    // 왕복에 딸린 이벤트가 다 전해질 시간을 준다.
    thread::sleep(Duration::from_millis(50));
    let before = calls.load(Relaxed);
    thread::sleep(IDLE);
    let idle = calls.load(Relaxed) - before;
    exchange(b"pong");

    runtime.stop();
    runtime.join().unwrap();
    idle
}

#[test]
fn idle_connection_registered_for_reading_does_not_wake_the_thread() {
    let calls = idle_calls(Interest::READABLE);
    assert!(calls <= IDLE_CALLS, "called {calls} times while idle");
}

#[test]
fn idle_connection_registered_for_both_does_not_wake_the_thread() {
    let calls = idle_calls(Interest::READABLE | Interest::WRITABLE);
    assert!(calls <= IDLE_CALLS, "called {calls} times while idle");
}
