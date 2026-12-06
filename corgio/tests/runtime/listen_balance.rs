//! Each listening socket places its connections by its own balance (`Builder::listen_with`), and a listening socket
//! with `Balance::Handler` asks `Handler::place` which thread takes each connection.

use crate::common::{connect, runtime_panic, TIMEOUT};
use corgio::{Balance, Builder, Completion, Context, Handler, Runtime, Sock};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};

/// What `place` returns, from the thread it runs on and the listening socket number.
type Pick = fn(thread: usize, listener: usize) -> Option<usize>;

/// What the handler saw, with the thread it ran on.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Place {
        thread: usize,
        listener: usize,
        peer: SocketAddr,
    },
    Accepted {
        thread: usize,
        listener: usize,
        peer: SocketAddr,
    },
    Message {
        thread: usize,
    },
    After {
        thread: usize,
    },
}

// A handler that reports `place`, `accepted` and messages, and holds the connections it takes.
struct Placer {
    pick: Pick,
    // `place` sends a message to the thread it picks before it returns.
    mark: bool,
    // `after_completions` is reported.
    after: bool,
    seen: Sender<Seen>,
    conns: Vec<Sock>,
}

impl Handler for Placer {
    type Message = ();

    fn place(
        &mut self,
        cx: &mut Context<'_, ()>,
        listener: usize,
        peer: SocketAddr,
    ) -> Option<usize> {
        let thread = cx.thread();
        self.seen
            .send(Seen::Place {
                thread,
                listener,
                peer,
            })
            .unwrap();
        let chosen = (self.pick)(thread, listener);
        if let (true, Some(chosen)) = (self.mark, chosen) {
            cx.handle().send(chosen, ()).unwrap();
        }
        chosen
    }

    fn accepted(&mut self, cx: &mut Context<'_, ()>, listener: usize, sock: Sock) {
        let peer = cx.peer_addr(sock).unwrap();
        self.conns.push(sock);
        let thread = cx.thread();
        self.seen
            .send(Seen::Accepted {
                thread,
                listener,
                peer,
            })
            .unwrap();
    }

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, ()>, _mark: ()) {
        let thread = cx.thread();
        self.seen.send(Seen::Message { thread }).unwrap();
    }

    fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
        if self.after {
            let thread = cx.thread();
            self.seen.send(Seen::After { thread }).unwrap();
        }
    }
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

struct Server {
    runtime: Runtime<()>,
    seen: Receiver<Seen>,
    // Every `place` call seen so far.
    places: Vec<Seen>,
    // Clients held so the connections are not dropped.
    clients: Vec<TcpStream>,
}

impl Server {
    fn start(builder: Builder, pick: Pick) -> Server {
        Server::start_with(builder, pick, false, false)
    }

    // `mark` and `after` are those of `Placer`.
    fn start_with(builder: Builder, pick: Pick, mark: bool, after: bool) -> Server {
        let (seen, seen_rx) = mpsc::channel();
        let runtime = builder
            .start(move |_cx| Placer {
                pick,
                mark,
                after,
                seen: seen.clone(),
                conns: Vec::new(),
            })
            .unwrap();
        Server {
            runtime,
            seen: seen_rx,
            places: Vec::new(),
            clients: Vec::new(),
        }
    }

    // Connects to listening socket `listener`, waits until the handler takes the connection, and returns the
    // thread that took it. The `place` calls seen meanwhile are kept in `places`.
    fn connect(&mut self, listener: usize) -> usize {
        let client = connect(self.runtime.local_addrs()[listener]);
        let addr = client.local_addr().unwrap();
        self.clients.push(client);
        loop {
            match self.seen.recv_timeout(TIMEOUT).unwrap() {
                place @ Seen::Place { .. } => self.places.push(place),
                Seen::Accepted {
                    thread,
                    listener: got,
                    peer,
                } => {
                    assert_eq!((got, peer), (listener, addr));
                    return thread;
                }
                other => panic!("{other:?}"),
            }
        }
    }

    // Connects to each listening socket in `listeners` in order and returns the threads that took them.
    fn connect_all(&mut self, listeners: &[usize]) -> Vec<usize> {
        listeners
            .iter()
            .map(|&listener| self.connect(listener))
            .collect()
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }
}

#[test]
fn each_listening_socket_places_by_its_own_balance() {
    // Listening socket 0 (thread 0) places in turn; listening socket 1 (thread 1) asks `place`, which picks
    // thread 2.
    let builder = Builder::new()
        .threads(3)
        .listen(any())
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| Some(2));
    let threads = server.connect_all(&[0, 1, 0, 1, 0, 1, 0, 1]);
    // Connections `place` placed do not take a turn, so listening socket 0 still goes 0, 1, 2, 0.
    assert_eq!(threads, [0, 2, 1, 2, 2, 2, 0, 2]);
    assert_eq!(server.places.len(), 4);
    server.stop();
}

// Connects once to listening socket 0 (owned by thread 0), whose `place` sends a message to the thread it picks
// and returns it, and returns what the handler reported in order.
fn mark_and_place(pick: Pick) -> Vec<Seen> {
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::Handler);
    let server = Server::start_with(builder, pick, true, false);
    let client = connect(server.runtime.local_addrs()[0]);
    let seen = (0..3)
        .map(|_| server.seen.recv_timeout(TIMEOUT).unwrap())
        .collect();
    drop(client);
    server.stop();
    seen
}

#[test]
fn place_on_this_thread_delivers_before_the_message_queue() {
    // The connection is given to the handler on the spot, so it comes before the message `place` put in this
    // thread's queue. Through the queue it would come after it.
    let seen = mark_and_place(|thread, _| Some(thread));
    assert!(matches!(seen[0], Seen::Place { thread: 0, .. }), "{seen:?}");
    assert!(
        matches!(seen[1], Seen::Accepted { thread: 0, .. }),
        "{seen:?}"
    );
    assert_eq!(seen[2], Seen::Message { thread: 0 });
}

#[test]
fn place_on_another_thread_delivers_through_the_message_queue() {
    // The connection travels in thread 1's queue behind the message `place` sent there first.
    let seen = mark_and_place(|_, _| Some(1));
    assert!(matches!(seen[0], Seen::Place { thread: 0, .. }), "{seen:?}");
    assert_eq!(seen[1], Seen::Message { thread: 1 });
    assert!(
        matches!(seen[2], Seen::Accepted { thread: 1, .. }),
        "{seen:?}"
    );
}

#[test]
fn a_round_that_only_called_place_ends_with_after_completions() {
    // Thread 0 owns the listening socket and hands every connection to thread 1, so in that round its handler is
    // called only through `place`.
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::Handler);
    let server = Server::start_with(builder, |_, _| Some(1), false, true);
    let _client = connect(server.runtime.local_addrs()[0]);
    loop {
        match server.seen.recv_timeout(TIMEOUT).unwrap() {
            Seen::After { thread: 0 } => break,
            Seen::Accepted { thread: 0, .. } => panic!("thread 0 took the connection"),
            _ => {}
        }
    }
    server.stop();
}

#[test]
fn place_on_another_thread_hands_over() {
    let builder = Builder::new()
        .threads(3)
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| Some(1));
    assert_eq!(server.connect_all(&[0, 0, 0]), [1, 1, 1]);
    // `place` runs on thread 0, which owns the listening socket.
    for place in &server.places {
        assert!(matches!(place, Seen::Place { thread: 0, .. }), "{place:?}");
    }
    server.stop();
}

#[test]
fn place_returning_none_places_in_turn() {
    // Listening socket 0 places in turn, and listening socket 1 asks `place`, which leaves it to the turn. Both
    // share one turn.
    let builder = Builder::new()
        .threads(2)
        .listen(any())
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| None);
    assert_eq!(server.connect_all(&[0, 1, 1, 0, 1]), [0, 1, 0, 1, 0]);
    assert_eq!(server.places.len(), 3);
    server.stop();
}

#[test]
fn place_is_called_only_for_handler_sockets() {
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::RoundRobin)
        .listen_with(any(), Balance::FewestSources)
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| None);
    server.connect_all(&[0, 1, 0, 1, 2, 2]);
    // Accepting is over before `accepted` is reported, so every `place` call has been reported by now.
    let listeners: Vec<usize> = server
        .places
        .iter()
        .map(|place| match place {
            Seen::Place { listener, .. } => *listener,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(listeners, [2, 2]);
    server.stop();
}

#[test]
fn place_gets_the_listener_number_and_the_peer_address() {
    // `balance` applies to every `listen` socket, whether it is called before or after `listen`.
    let builder = Builder::new()
        .threads(2)
        .listen(any())
        .listen_with(any(), Balance::RoundRobin)
        .listen(any())
        .balance(Balance::Handler);
    let mut server = Server::start(builder, |_, _| Some(1));
    // Listening socket 1 places in turn, and its connection is the first one placed in turn.
    assert_eq!(server.connect_all(&[2, 1, 0]), [1, 0, 1]);
    let peers: Vec<SocketAddr> = server
        .clients
        .iter()
        .map(|client| client.local_addr().unwrap())
        .collect();
    // Listening sockets 0 and 2 are owned by thread 0.
    assert_eq!(
        server.places,
        [
            Seen::Place {
                thread: 0,
                listener: 2,
                peer: peers[0],
            },
            Seen::Place {
                thread: 0,
                listener: 0,
                peer: peers[2],
            },
        ]
    );
    server.stop();
}

#[test]
fn place_returning_a_thread_out_of_range_panics() {
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::Handler);
    let server = Server::start(builder, |_, _| Some(2));
    let _client = connect(server.runtime.local_addrs()[0]);
    let Server { runtime, seen, .. } = server;
    let text = runtime_panic(runtime);
    drop(seen);
    assert_eq!(
        text,
        "Handler::place returned thread 2, but the runtime has 2 threads"
    );
}

#[test]
fn fewest_sources_counts_connections_place_placed() {
    // Listening socket 0 (thread 0) hands connections to the thread with the fewest sockets; listening socket 1
    // (thread 1) asks `place`, which puts every connection on thread 1.
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::FewestSources)
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| Some(1));
    assert_eq!(server.connect_all(&[1, 1, 1]), [1, 1, 1]);
    // Thread 1 holds 3 sockets and thread 0 none, so listening socket 0 fills thread 0 up to 3.
    assert_eq!(server.connect_all(&[0, 0, 0]), [0, 0, 0]);
    server.stop();
}

#[test]
fn fewest_sources_counts_connections_every_balance_placed() {
    // Listening socket 0 hands connections to the thread with the fewest sockets, listening socket 1 places in
    // turn, and listening socket 2 asks `place`, which picks thread 1.
    let builder = Builder::new()
        .threads(2)
        .listen_with(any(), Balance::FewestSources)
        .listen_with(any(), Balance::RoundRobin)
        .listen_with(any(), Balance::Handler);
    let mut server = Server::start(builder, |_, _| Some(1));
    // The connection placed in turn goes to thread 0 and the one `place` placed to thread 1. Both are counted, so
    // the threads tie and listening socket 0 picks from its turn, thread 1.
    assert_eq!(server.connect_all(&[1, 2, 0]), [0, 1, 1]);
    server.stop();
}
