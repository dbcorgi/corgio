//! 받은 연결은 받은 순서대로 스레드에 돌아가며 맡겨진다(n번째 연결은 n % 스레드 수번 스레드). 옛 준비 방식
//! 테스트(`tests/distribution.rs`)에서 옮겼다.

use crate::common::connect;
use corgio::{Buf, Builder, Completion, Context, Handler, Io, Sock};
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const THREADS: usize = 3;
// 닫기 요청의 토큰에 더하는 비트. 보내기 토큰(연결 자리)과 겹치지 않는다.
const CLOSE: u64 = 1 << 40;

// 맡은 연결에 자기 스레드 번호, 리슨 소켓 번호, 상대 포트를 적어 보내고 닫는 핸들러.
// 메시지를 받으면 그 시간만큼 스레드를 붙들어 둔다.
struct Tag {
    // 스레드별로 맡은 연결 수.
    accepted: Arc<[AtomicUsize]>,
    // 보내는 중인 연결과 그 버퍼. 자리 번호가 보내기 토큰이다.
    sending: Vec<Option<(Sock, Buf)>>,
}

impl Handler for Tag {
    type Message = Duration;

    fn accepted(&mut self, cx: &mut Context<'_, Duration>, listener: usize, sock: Sock) {
        self.accepted[cx.thread()].fetch_add(1, Relaxed);
        let peer = cx.peer_addr(sock).unwrap();
        let [port_high, port_low] = peer.port().to_be_bytes();
        let tag = [cx.thread() as u8, listener as u8, port_high, port_low];
        let mut buf = cx.alloc().expect("a free buffer");
        cx.spare(&mut buf)[..tag.len()].copy_from_slice(&tag);
        buf.fill(tag.len());
        let token = self.sending.len() as u64;
        cx.send(sock, &buf, token);
        self.sending.push(Some((sock, buf)));
    }

    fn completed(&mut self, cx: &mut Context<'_, Duration>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            return;
        }
        let (sock, buf) = self.sending[token as usize].take().unwrap();
        // 새 소켓의 보내기 버퍼는 비어 있으므로 4바이트는 한 번에 들어간다.
        let Completion::Sent(result) = completion else {
            panic!("expected Sent, got {completion:?}");
        };
        assert_eq!(result.unwrap(), buf.len());
        cx.release(buf);
        cx.close(sock, token | CLOSE);
    }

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
        // 돌아가며 맡기기(`Balance::RoundRobin`)는 poll 길의 약속이다. io_uring 길은 커널이 SO_REUSEPORT로 나눈다.
        .io(Io::Poll)
        .threads(THREADS)
        .listen(any)
        .listen(any)
        .start(move |_cx| Tag {
            accepted: Arc::clone(&counters),
            sending: Vec::new(),
        })
        .unwrap();
    let addrs = runtime.local_addrs().to_vec();
    assert_eq!(addrs.len(), 2);

    // 앞 연결의 답을 다 받고 나서 다음 연결을 맺으므로, 맺은 순서가 곧 런타임이 받은 순서다.
    // 순번은 리슨 소켓을 통틀어 세므로 두 리슨 소켓을 번갈아 써도 규칙은 같다.
    const CONNECTIONS: usize = 4 * THREADS;
    for n in 0..CONNECTIONS {
        let listener = n % addrs.len();
        let mut client = connect(addrs[listener]);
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
        // 돌아가며 맡기기(`Balance::RoundRobin`)는 poll 길의 약속이다. io_uring 길은 커널이 SO_REUSEPORT로 나눈다.
        .io(Io::Poll)
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Tag {
            accepted: Arc::clone(&counters),
            sending: Vec::new(),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];

    // 리슨 소켓을 가진 0번 스레드를 붙들어 두고 그동안 연결을 쌓는다. 스레드가 풀려나면 한 차례에
    // 수락하는 상한(64개)보다 많은 연결이 기다리고 있으므로, 리슨 소켓은 다음 바퀴에 마저 수락해야 한다.
    const CONNECTIONS: usize = 100;
    runtime
        .handle()
        .send(0, Duration::from_millis(300))
        .unwrap();
    thread::sleep(Duration::from_millis(50));
    let clients: Vec<_> = (0..CONNECTIONS).map(|_| connect(addr)).collect();

    // 연결은 맺은 순서대로 대기열에 들어가고 그 순서대로 수락된다.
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
