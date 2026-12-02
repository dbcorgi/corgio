//! `Balance::FewestSources`는 등록된 소켓이 가장 적은 스레드에 연결을 맡기고, 값이 같으면 돌아가며 맡긴다.
//! `Balance::RoundRobin`은 소켓 수와 상관없이 돌아가며 맡긴다.

mod common;

use corgio::mio::net::{TcpStream, UdpSocket};
use corgio::mio::Interest;
use corgio::{Balance, Builder, Context, Handler, Id, Ready, Runtime};
use std::net::SocketAddr;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

const THREADS: usize = 2;

// 런타임이 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
const TIMEOUT: Duration = Duration::from_secs(10);

// 0번 스레드가 시작할 때 등록해 두는 UDP 소켓 수.
const BUSY: usize = 3;

// 맡은 연결을 등록해 쥐고 있다가, 등록을 마친 뒤 자기 스레드 번호를 알리는 핸들러. 0번 스레드는
// 시작할 때 UDP 소켓을 등록해 두고, 메시지를 받으면 그것들의 등록을 해제한 뒤 알린다.
struct Hold {
    conns: Vec<TcpStream>,
    udp: Vec<(Id, UdpSocket)>,
    accepted: Sender<usize>,
    released: Sender<()>,
}

impl Handler for Hold {
    type Message = ();

    fn accepted(
        &mut self,
        cx: &mut Context<'_, ()>,
        _listener: usize,
        mut stream: TcpStream,
        _peer: SocketAddr,
    ) {
        cx.register(&mut stream, Interest::READABLE).unwrap();
        self.conns.push(stream);
        self.accepted.send(cx.thread()).unwrap();
    }

    fn ready(&mut self, _cx: &mut Context<'_, ()>, _id: Id, _ready: Ready) {}

    fn message(&mut self, cx: &mut Context<'_, ()>, _release: ()) {
        for (id, mut socket) in self.udp.drain(..) {
            cx.deregister(id, &mut socket).unwrap();
        }
        self.released.send(()).unwrap();
    }
}

struct Server {
    runtime: Runtime<()>,
    accepted: Receiver<usize>,
    released: Receiver<()>,
    // 연결을 끊지 않도록 쥐고 있는 클라이언트.
    clients: Vec<std::net::TcpStream>,
}

impl Server {
    // 스레드 2개와 리슨 소켓 하나로 시작한다. `busy`면 0번 스레드가 UDP 소켓 3개를 등록해 둔다.
    // 리슨 소켓은 0번 스레드가 맡고, 0번 스레드는 핸들러를 만든 뒤에 수락하므로 첫 연결을 고를 때
    // 이미 UDP 소켓이 셈에 들어 있다.
    fn start(balance: Balance, busy: bool) -> Server {
        let (accepted, accepted_rx) = mpsc::channel();
        let (released, released_rx) = mpsc::channel();
        let runtime = Builder::new()
            .threads(THREADS)
            .balance(balance)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |cx| {
                let mut udp = Vec::new();
                if busy && cx.thread() == 0 {
                    for _ in 0..BUSY {
                        let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
                        let id = cx.register(&mut socket, Interest::READABLE).unwrap();
                        udp.push((id, socket));
                    }
                }
                Hold {
                    conns: Vec::new(),
                    udp,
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
        }
    }

    // 연결을 하나씩 맺고, 핸들러가 등록을 마칠 때까지 기다린 뒤 다음 연결을 맺는다. 그래서 연결을 고를
    // 때마다 앞선 연결이 모두 셈에 들어 있다. 연결마다 맡은 스레드를 돌려준다.
    fn connect(&mut self, connections: usize) -> Vec<usize> {
        let addr = self.runtime.local_addrs()[0];
        (0..connections)
            .map(|_| {
                self.clients.push(common::connect(addr));
                self.accepted.recv_timeout(TIMEOUT).unwrap()
            })
            .collect()
    }

    // 0번 스레드의 UDP 소켓을 모두 해제하고, 해제를 마칠 때까지 기다린다.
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
    // 해제하면 0번 스레드는 0, 1번 스레드는 3이다.
    server.release();
    assert_eq!(server.connect(2), [0, 0]);
    server.stop();
}

#[test]
fn round_robin_ignores_registered_sources() {
    let mut server = Server::start(Balance::RoundRobin, true);
    assert_eq!(server.connect(4), [0, 1, 0, 1]);
    server.stop();
}
