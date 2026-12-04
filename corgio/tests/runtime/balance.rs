//! `Balance::FewestSources` assigns a connection to the thread with the fewest sockets, and in turn when the
//! counts are equal. `Balance::RoundRobin` assigns in turn regardless of socket counts. Moved from the old
//! readiness-based tests (`tests/balance.rs`). The sockets that raise the count are TCP sockets connected
//! (`connect`) by the function that creates the handler, instead of UDP sockets.

use crate::common::{connect, TIMEOUT};
use corgio::{Balance, Builder, Completion, Context, Handler, Io, Runtime, Sock};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};

const THREADS: usize = 2;

// The number of sockets thread 0 connects when it starts.
const BUSY: usize = 3;

// A handler that holds the connections assigned to it and reports its thread number. Thread 0 connects sockets
// when it starts, and when it receives a message it closes them and then reports.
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

    // The results of connect and close are ignored.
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
    // Clients held so the connections are not dropped.
    clients: Vec<TcpStream>,
    // Where thread 0 connects to. Connections are only left in the backlog queue and not accepted.
    _target: TcpListener,
}

impl Server {
    // Starts with 2 threads and one listening socket. With `busy`, thread 0 connects 3 sockets. Thread 0 owns the
    // listening socket and accepts after creating the handler, so those sockets are already in the count when the
    // first connection is placed.
    fn start(balance: Balance, busy: bool) -> Server {
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let dial_to: SocketAddr = target.local_addr().unwrap();
        let (accepted, accepted_rx) = mpsc::channel();
        let (released, released_rx) = mpsc::channel();
        let runtime = Builder::new()
            // `Balance` is used only on the poll path. On the io_uring path the kernel distributes with
            // SO_REUSEPORT.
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

    // Connects one at a time, waiting until the handler accepts before connecting the next. So every earlier
    // connection is in the count each time a connection is placed. Returns the thread assigned to each
    // connection.
    fn connect(&mut self, connections: usize) -> Vec<usize> {
        let addr = self.runtime.local_addrs()[0];
        (0..connections)
            .map(|_| {
                self.clients.push(connect(addr));
                self.accepted.recv_timeout(TIMEOUT).unwrap()
            })
            .collect()
    }

    // Closes all of thread 0's sockets and waits until the closes finish.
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
    // Thread 0 starts at 3 and thread 1 at 0. Thread 1 accepts until it reaches 3.
    assert_eq!(server.connect(3), [1, 1, 1]);
    server.stop();
}

#[test]
fn released_sources_make_room_again() {
    let mut server = Server::start(Balance::FewestSources, true);
    assert_eq!(server.connect(3), [1, 1, 1]);
    // After closing, thread 0 is at 0 and thread 1 at 3.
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
