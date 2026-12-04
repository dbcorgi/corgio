//! `Balance::FewestSources`는 소켓이 가장 적은 스레드에 연결을 맡기고, 값이 같으면 돌아가며 맡긴다.
//! `Balance::RoundRobin`은 소켓 수와 상관없이 돌아가며 맡긴다. 옛 준비 방식 테스트(`tests/balance.rs`)에서
//! 옮겼다. 셈을 올리는 소켓은 UDP 소켓 대신 핸들러를 만드는 함수가 맺는(`connect`) TCP 소켓이다.

use crate::common::{connect, TIMEOUT};
use corgio::{Balance, Builder, Completion, Context, Handler, Io, Runtime, Sock};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};

const THREADS: usize = 2;

// 0번 스레드가 시작할 때 맺어 두는 소켓 수.
const BUSY: usize = 3;

// 맡은 연결을 쥐고 있다가 자기 스레드 번호를 알리는 핸들러. 0번 스레드는 시작할 때 소켓을 맺어 두고,
// 메시지를 받으면 그것들을 닫은 뒤 알린다.
struct Hold {
    conns: Vec<Sock>,
    busy: Vec<Sock>,
    accepted: Sender<usize>,
    released: Sender<()>,
}

impl Handler for Hold {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        self.conns.push(sock);
        self.accepted.send(cx.thread()).unwrap();
    }

    // 맺기와 닫기의 결과는 보지 않는다.
    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, ()>, _release: ()) {
        for sock in self.busy.drain(..) {
            cx.close(sock, 0);
        }
        self.released.send(()).unwrap();
    }
}

struct Server {
    runtime: Runtime<()>,
    accepted: Receiver<usize>,
    released: Receiver<()>,
    // 연결을 끊지 않도록 쥐고 있는 클라이언트.
    clients: Vec<TcpStream>,
    // 0번 스레드가 맺는 곳. 대기열에 두기만 하고 수락하지 않는다.
    _target: TcpListener,
}

impl Server {
    // 스레드 2개와 리슨 소켓 하나로 시작한다. `busy`면 0번 스레드가 소켓 3개를 맺어 둔다. 리슨 소켓은 0번
    // 스레드가 맡고, 0번 스레드는 핸들러를 만든 뒤에 수락하므로 첫 연결을 고를 때 이미 그 소켓들이 셈에 들어
    // 있다.
    fn start(balance: Balance, busy: bool) -> Server {
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let dial_to: SocketAddr = target.local_addr().unwrap();
        let (accepted, accepted_rx) = mpsc::channel();
        let (released, released_rx) = mpsc::channel();
        let runtime = Builder::new()
            // `Balance`는 poll 길에서만 쓴다. io_uring 길은 커널이 SO_REUSEPORT로 나눈다.
            .io(Io::Poll)
            .threads(THREADS)
            .balance(balance)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |cx| {
                let mut socks = Vec::new();
                if busy && cx.thread() == 0 {
                    for _ in 0..BUSY {
                        socks.push(cx.connect(dial_to, 0));
                    }
                }
                Hold {
                    conns: Vec::new(),
                    busy: socks,
                    accepted: accepted.clone(),
                    released: released.clone(),
                }
            })
            .unwrap();
        Server {
            runtime,
            accepted: accepted_rx,
            released: released_rx,
            clients: Vec::new(),
            _target: target,
        }
    }

    // 연결을 하나씩 맺고, 핸들러가 받을 때까지 기다린 뒤 다음 연결을 맺는다. 그래서 연결을 고를 때마다 앞선
    // 연결이 모두 셈에 들어 있다. 연결마다 맡은 스레드를 돌려준다.
    fn connect(&mut self, connections: usize) -> Vec<usize> {
        let addr = self.runtime.local_addrs()[0];
        (0..connections)
            .map(|_| {
                self.clients.push(connect(addr));
                self.accepted.recv_timeout(TIMEOUT).unwrap()
            })
            .collect()
    }

    // 0번 스레드의 소켓을 모두 닫고, 닫기를 마칠 때까지 기다린다.
    fn release(&self) {
        self.runtime.handle().send(0, ()).unwrap();
        self.released.recv_timeout(TIMEOUT).unwrap();
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }
}

#[test]
fn ties_are_broken_in_turn() {
    let mut server = Server::start(Balance::FewestSources, false);
    assert_eq!(server.connect(4), [0, 1, 0, 1]);
    server.stop();
}

#[test]
fn thread_with_more_sources_is_avoided() {
    let mut server = Server::start(Balance::FewestSources, true);
    // 0번 스레드는 3, 1번 스레드는 0에서 시작한다. 1번 스레드가 3이 될 때까지 1번 스레드가 받는다.
    assert_eq!(server.connect(3), [1, 1, 1]);
    server.stop();
}

#[test]
fn released_sources_make_room_again() {
    let mut server = Server::start(Balance::FewestSources, true);
    assert_eq!(server.connect(3), [1, 1, 1]);
    // 닫으면 0번 스레드는 0, 1번 스레드는 3이다.
    server.release();
    assert_eq!(server.connect(2), [0, 0]);
    server.stop();
}

#[test]
fn round_robin_ignores_the_number_of_sockets() {
    let mut server = Server::start(Balance::RoundRobin, true);
    assert_eq!(server.connect(4), [0, 1, 0, 1]);
    server.stop();
}
