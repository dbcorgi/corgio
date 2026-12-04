//! Accepted connections are handed to threads in turn, in the order they were accepted (the nth connection goes to
//! thread n % thread count). Moved from the old readiness-based test (`tests/distribution.rs`).

use crate::common::connect;
use corgio::{Buf, Builder, Completion, Context, Handler, Io, Sock};
use std::io::Read;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const THREADS: usize = 3;
// The bit added to the token of a close request. It does not overlap send tokens (connection slots).
const CLOSE: u64 = 1 << 40;

// A handler that writes its thread number, the listening socket number, and the peer port to each connection it
// is given, sends it, and closes the connection. On a message, it holds the thread for that long.
struct Tag {
    // The number of connections given to each thread.
    accepted: Arc<[AtomicUsize]>,
    // Connections that are sending, and their buffers. The slot number is the send token.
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
        // A new socket's send buffer is empty, so the 4 bytes go out at once.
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
        // Handing out in turn (`Balance::RoundRobin`) is a guarantee of the poll path. On the io_uring path the
        // kernel splits connections with SO_REUSEPORT.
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

    // The next connection is made only after the previous connection's reply is fully received, so the order in
    // which connections are made is the order in which the runtime accepted them.
    // The sequence number counts across all listening sockets, so the rule holds even when two listening sockets
    // are used in turn.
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
        // Handing out in turn (`Balance::RoundRobin`) is a guarantee of the poll path. On the io_uring path the
        // kernel splits connections with SO_REUSEPORT.
        .io(Io::Poll)
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Tag {
            accepted: Arc::clone(&counters),
            sending: Vec::new(),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];

    // Holds thread 0, which owns the listening socket, and piles up connections meanwhile. When the thread is
    // released, more connections are waiting than the cap on accepts at a time (64), so the listening socket must
    // accept the rest in the next round.
    const CONNECTIONS: usize = 100;
    runtime
        .handle()
        .send(0, Duration::from_millis(300))
        .unwrap();
    thread::sleep(Duration::from_millis(50));
    let clients: Vec<_> = (0..CONNECTIONS).map(|_| connect(addr)).collect();

    // Connections enter the backlog queue in the order they were made and are accepted in that order.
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
