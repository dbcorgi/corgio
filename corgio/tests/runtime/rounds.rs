//! Rounds: completions a handler makes on the spot, round after round, cannot keep the loop from accepting
//! connections or from reading sockets. A round delivers at most 256 completions; what is made beyond that waits
//! for the next round, and each part of a round that adds completions (accepting, reading) used to look at how
//! many already waited, so a handler that kept enough waiting shut it out for good.

use corgio::{Builder, Completion, Context, Handler, Sock, TimerId};
use std::io::Write;
use std::net::TcpStream;
use std::sync::mpsc;
use std::time::{Duration, Instant};

// The time limit for waits. Past it, the test fails instead of hanging.
const TIMEOUT: Duration = Duration::from_secs(10);

// What `Storm` reports.
#[derive(Debug, PartialEq)]
enum Event {
    // The first round of the storm ran.
    Storming,
    // A connection after the first was accepted.
    Accepted,
    // Bytes received on such a connection.
    Received(Vec<u8>),
}

// A handler that closes its first connection and from then on makes `storm` completions on the spot in every
// round: a timer that sets itself again for the next round arms that many receives on the dead number of the
// closed connection, each ending at once with `NotFound`. Later connections are reported, with a receive armed.
struct Storm {
    storm: usize,
    dead: Option<Sock>,
    storming: bool,
    events: mpsc::Sender<Event>,
}

impl Handler for Storm {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        if self.dead.is_none() {
            cx.close(sock, 1);
            self.dead = Some(sock);
            cx.set_timer(Instant::now(), 0);
            return;
        }
        cx.recv_vectored(sock, 2);
        self.events.send(Event::Accepted).unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        if let Completion::Recv(Ok(Some(buf)), _) = completion {
            let bytes = cx.bytes(&buf).to_vec();
            cx.release(buf);
            if token == 2 {
                self.events.send(Event::Received(bytes)).unwrap();
            }
        }
    }

    fn timer(&mut self, cx: &mut Context<'_, ()>, _timer: TimerId, _data: usize) {
        let dead = self
            .dead
            .expect("the timer is set after the first connection");
        for _ in 0..self.storm {
            cx.recv_vectored(dead, 3);
        }
        cx.set_timer(Instant::now(), 0);
        if !self.storming {
            self.storming = true;
            self.events.send(Event::Storming).unwrap();
        }
    }
}

// Starts a one-thread runtime with `Storm`, starts the storm with a first connection, waits until it runs, and
// returns the runtime and the events. A connection made later is accepted in a round of the storm.
fn storm(storm: usize) -> (corgio::Runtime<()>, mpsc::Receiver<Event>) {
    let (events, received) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Storm {
            storm,
            dead: None,
            storming: false,
            events: events.clone(),
        })
        .unwrap();
    // The first connection is closed by the handler, which starts the storm.
    drop(TcpStream::connect(runtime.local_addrs()[0]).unwrap());
    assert_eq!(received.recv_timeout(TIMEOUT), Ok(Event::Storming));
    (runtime, received)
}

/// Catches accepting that gives way to completions that wait already: with half a round's worth made on the
/// spot in every round, a connection was never accepted.
#[test]
fn completions_made_on_the_spot_do_not_keep_connections_from_being_accepted() {
    let (runtime, events) = storm(128);
    let _client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    assert_eq!(events.recv_timeout(TIMEOUT), Ok(Event::Accepted));
    runtime.stop();
    runtime.join().unwrap();
}

/// Catches reading that gives way to completions that wait already: with a whole round's worth made on the spot
/// in every round, a socket with bytes in it was never read.
#[test]
fn completions_made_on_the_spot_do_not_keep_sockets_from_being_read() {
    let (runtime, events) = storm(256);
    let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
    assert_eq!(events.recv_timeout(TIMEOUT), Ok(Event::Accepted));
    client.write_all(b"x").unwrap();
    assert_eq!(
        events.recv_timeout(TIMEOUT),
        Ok(Event::Received(b"x".to_vec()))
    );
    runtime.stop();
    runtime.join().unwrap();
}
