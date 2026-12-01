//! 받은 연결은 받은 순서대로 스레드에 돌아가며 맡겨진다(n번째 연결은 n % 스레드 수번 스레드).

use dbcorgi_pool::mio::net::TcpStream;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const THREADS: usize = 3;

// 맡은 연결에 자기 스레드 번호, 듣기 소켓 번호, 상대 포트를 적어 보내고 닫는 핸들러.
// 메시지를 받으면 그 시간만큼 스레드를 붙들어 둔다.
struct Tag {
    // 스레드별로 맡은 연결 수.
    accepted: Arc<[AtomicUsize]>,
}

impl Handler for Tag {
    type Message = Duration;

    fn accepted(
        &mut self,
        cx: &mut Context<'_, Duration>,
        listener: usize,
        mut stream: TcpStream,
        peer: SocketAddr,
    ) {
        self.accepted[cx.thread()].fetch_add(1, Relaxed);
        let [port_high, port_low] = peer.port().to_be_bytes();
        // 새 소켓의 보내기 버퍼는 비어 있으므로 4바이트는 한 번에 들어간다.
        let written = stream
            .write(&[cx.thread() as u8, listener as u8, port_high, port_low])
            .unwrap();
        assert_eq!(written, 4);
    }

    fn ready(&mut self, _cx: &mut Context<'_, Duration>, _id: Id, _ready: Ready) {}

    fn message(&mut self, _cx: &mut Context<'_, Duration>, hold: Duration) {
        thread::sleep(hold);
    }
}

#[test]
fn connections_are_assigned_round_robin() {
    let accepted: Arc<[AtomicUsize]> = (0..THREADS).map(|_| AtomicUsize::new(0)).collect();
    let counters = Arc::clone(&accepted);
    let any = "127.0.0.1:0".parse().unwrap();
    let runtime = Builder::new()
        .threads(THREADS)
        .listen(any)
        .listen(any)
        .start(move |_cx| Tag {
            accepted: Arc::clone(&counters),
        })
        .unwrap();
    let addrs = runtime.local_addrs().to_vec();
    assert_eq!(addrs.len(), 2);

    // 앞 연결의 답을 다 받고 나서 다음 연결을 맺으므로, 맺은 순서가 곧 런타임이 받은 순서다.
    // 순번은 듣기 소켓을 통틀어 세므로 두 듣기 소켓을 번갈아 써도 규칙은 같다.
    const CONNECTIONS: usize = 4 * THREADS;
    for n in 0..CONNECTIONS {
        let listener = n % addrs.len();
        let mut client = std::net::TcpStream::connect(addrs[listener]).unwrap();
        let mut tag = Vec::new();
        client.read_to_end(&mut tag).unwrap();

        let [port_high, port_low] = client.local_addr().unwrap().port().to_be_bytes();
        assert_eq!(
            tag,
            [(n % THREADS) as u8, listener as u8, port_high, port_low],
            "connection {n}"
        );
    }

    for count in accepted.iter() {
        assert_eq!(count.load(Relaxed), CONNECTIONS / THREADS);
    }
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn burst_larger_than_one_accept_turn_is_fully_accepted() {
    let accepted: Arc<[AtomicUsize]> = (0..THREADS).map(|_| AtomicUsize::new(0)).collect();
    let counters = Arc::clone(&accepted);
    let runtime = Builder::new()
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Tag {
            accepted: Arc::clone(&counters),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];

    // 듣기 소켓을 가진 0번 스레드를 붙들어 두고 그동안 연결을 쌓는다. 스레드가 풀려나면 한 차례에
    // 받는 상한(64개)보다 많은 연결이 기다리고 있으므로, 듣기 소켓은 차례를 다시 청해 가며 받아야 한다.
    const CONNECTIONS: usize = 100;
    runtime
        .handle()
        .send(0, Duration::from_millis(300))
        .unwrap();
    thread::sleep(Duration::from_millis(50));
    let clients: Vec<_> = (0..CONNECTIONS)
        .map(|_| std::net::TcpStream::connect(addr).unwrap())
        .collect();

    // 연결은 맺은 순서대로 대기열에 들어가고 그 순서대로 받아진다.
    for (n, mut client) in clients.into_iter().enumerate() {
        let mut tag = Vec::new();
        client.read_to_end(&mut tag).unwrap();
        assert_eq!(tag.len(), 4, "connection {n}");
        assert_eq!(tag[0], (n % THREADS) as u8, "connection {n}");
    }
    let counts: Vec<usize> = accepted.iter().map(|count| count.load(Relaxed)).collect();
    assert_eq!(counts, [34, 33, 33]);
    runtime.stop();
    runtime.join().unwrap();
}
