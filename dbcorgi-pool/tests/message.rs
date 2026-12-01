//! 메시지: 런타임 밖에서 스레드로, 스레드에서 다른 스레드로. 소켓을 실어 넘기는 길도 이것이다.

use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready, SendError};
use std::io::{ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::sync::mpsc;
use std::time::Duration;

const THREADS: usize = 3;

// 받은 메시지를 (자기 스레드 번호, 메시지)로 시험에 알리고, 남은 횟수가 있으면 다음 스레드로 넘기는 핸들러.
struct Hop {
    seen: mpsc::Sender<(usize, u32)>,
}

impl Handler for Hop {
    type Message = u32;

    fn ready(&mut self, _cx: &mut Context<'_, u32>, _id: Id, _ready: Ready) {}

    fn message(&mut self, cx: &mut Context<'_, u32>, hops_left: u32) {
        self.seen.send((cx.thread(), hops_left)).unwrap();
        if hops_left > 0 {
            let next = (cx.thread() + 1) % cx.threads();
            cx.handle().send(next, hops_left - 1).unwrap();
        }
    }
}

#[test]
fn messages_arrive_exactly_once() {
    let (seen, reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(THREADS)
        .start(move |_cx| Hop { seen: seen.clone() })
        .unwrap();
    assert_eq!(runtime.handle().threads(), THREADS);

    // 밖에서 0번 스레드로 하나를 보내면 스레드를 돌며 다섯 번 더 넘겨진다.
    runtime.handle().send(0, 5).unwrap();
    let expected = [(0, 5), (1, 4), (2, 3), (0, 2), (1, 1), (2, 0)];
    for report in expected {
        assert_eq!(
            reports.recv_timeout(Duration::from_secs(10)).unwrap(),
            report
        );
    }

    // 밖에서 스레드마다 하나씩, 런타임 밖의 다른 스레드에서 복제한 손잡이로 보낸다.
    let handle = runtime.handle().clone();
    std::thread::spawn(move || {
        for thread in 0..THREADS {
            handle.send(thread, 0).unwrap();
        }
    })
    .join()
    .unwrap();
    let mut direct: Vec<_> = (0..THREADS)
        .map(|_| reports.recv_timeout(Duration::from_secs(10)).unwrap())
        .collect();
    direct.sort_unstable();
    assert_eq!(direct, [(0, 0), (1, 0), (2, 0)]);

    // 더 온 것이 없어야 한다. 멈추고 나면 핸들러(보내는 쪽 끝)가 모두 버려져 채널이 닫힌다.
    runtime.stop();
    runtime.join().unwrap();
    assert_eq!(reports.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

#[test]
fn sending_to_a_stopped_runtime_returns_the_message() {
    let (seen, _reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Hop { seen: seen.clone() })
        .unwrap();
    let handle = runtime.handle().clone();
    runtime.stop();
    runtime.join().unwrap();

    let SendError(returned) = handle.send(0, 42).unwrap_err();
    assert_eq!(returned, 42);
}

// 받은 연결에서 한 바이트를 읽은 뒤 다음 스레드로 넘기고, 넘겨받은 스레드는 다음 한 바이트에 자기
// 스레드 번호로 답하는 핸들러.
#[derive(Default)]
struct Pass {
    // 이 스레드가 받아서 아직 넘기지 않은 연결.
    fresh: Option<(Id, TcpStream)>,
    // 넘겨받은 연결.
    adopted: Option<(Id, TcpStream)>,
}

impl Handler for Pass {
    type Message = std::net::TcpStream;

    fn accepted(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        let id = cx.register(&mut stream, Interest::READABLE).unwrap();
        self.fresh = Some((id, stream));
    }

    fn ready(&mut self, cx: &mut Context<'_, Self::Message>, id: Id, _ready: Ready) {
        let mut byte = [0];
        if self.fresh.as_ref().is_some_and(|(fresh, _)| *fresh == id) {
            let (_, mut stream) = self.fresh.take().unwrap();
            assert_eq!(stream.read(&mut byte).unwrap(), 1);
            // 등록을 풀고 표준 라이브러리 소켓으로 바꿔 다음 스레드에 넘긴다.
            cx.deregister(id, &mut stream).unwrap();
            let next = (cx.thread() + 1) % cx.threads();
            cx.handle()
                .send(next, std::net::TcpStream::from(stream))
                .unwrap();
            return;
        }
        let (_, stream) = self.adopted.as_mut().unwrap();
        match stream.read(&mut byte) {
            Ok(1) => assert_eq!(stream.write(&[cx.thread() as u8]).unwrap(), 1),
            Ok(n) => panic!("read {n} bytes"),
            // 등록할 때 온 소식일 뿐 아직 읽을 것이 없다. 다음 소식을 기다린다.
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => panic!("read: {e}"),
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Self::Message>, stream: std::net::TcpStream) {
        // 넘어온 소켓을 이 스레드의 Poll에 새로 등록한다.
        let mut stream = TcpStream::from_std(stream);
        let id = cx.register(&mut stream, Interest::READABLE).unwrap();
        self.adopted = Some((id, stream));
    }
}

#[test]
fn socket_handed_to_another_thread_keeps_working() {
    let runtime = Builder::new()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Pass::default())
        .unwrap();

    // 첫 연결은 0번 스레드가 맡고, 첫 바이트를 읽은 뒤 1번 스레드로 넘긴다.
    let mut client = std::net::TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    client.write_all(b"a").unwrap();
    client.write_all(b"b").unwrap();
    let mut reply = [0xff];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(reply, [1]);

    runtime.stop();
    runtime.join().unwrap();
}

// 받은 수를 시험에 알리는 핸들러. 0을 받으면 먼저 스레드를 잠깐 붙들어 둔다.
struct Record {
    seen: mpsc::Sender<u32>,
}

impl Handler for Record {
    type Message = u32;

    fn ready(&mut self, _cx: &mut Context<'_, u32>, _id: Id, _ready: Ready) {}

    fn message(&mut self, _cx: &mut Context<'_, u32>, number: u32) {
        if number == 0 {
            std::thread::sleep(Duration::from_millis(200));
        }
        self.seen.send(number).unwrap();
    }
}

#[test]
fn burst_larger_than_one_inbox_batch_arrives_in_order() {
    let (seen, reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Record { seen: seen.clone() })
        .unwrap();

    // 첫 메시지가 스레드를 붙든 동안 나머지가 우편함에 쌓인다. 한 바퀴에 꺼내는 상한(256개)보다
    // 많으므로 여러 바퀴에 걸쳐 꺼내야 하고, 그래도 빠지거나 겹치거나 순서가 바뀌면 안 된다.
    const MESSAGES: u32 = 1000;
    for number in 0..MESSAGES {
        runtime.handle().send(0, number).unwrap();
    }
    for number in 0..MESSAGES {
        assert_eq!(
            reports.recv_timeout(Duration::from_secs(10)).unwrap(),
            number
        );
    }

    runtime.stop();
    runtime.join().unwrap();
    assert_eq!(reports.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}
