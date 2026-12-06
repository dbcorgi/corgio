//! A handler that sends back what it receives. Several connections get back data larger than a buffer completely
//! and in order, small messages go back and forth on every thread, a client that closed only its send side still
//! receives the rest, and events beyond the event buffer are not lost.
//! The last three were moved from the old readiness-based tests (`tests/echo.rs`).

use crate::common::{bound_buffers, connect, TIMEOUT};
use corgio::{Buf, Completion, Context, Handler, Sock};
use corgio::{Builder, Runtime};
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::thread;

// The number of bytes sent per connection. It is larger than one read (`read_size`), so it is received and sent
// several times.
const LEN: usize = 1024 * 1024;
const CLIENTS: usize = 4;

struct Conn {
    sock: Sock,
    // The buffer being sent back.
    sending: Option<Buf>,
}

// Arms a one-shot receive per connection, and arms the next receive after the received buffer has been sent back
// in full. The token is the connection number × 2, plus 0 for a receive or 1 for a send.
struct Echo {
    conns: Vec<Option<Conn>>,
}

impl Handler for Echo {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        let key = self.conns.len() as u64;
        self.conns.push(Some(Conn {
            sock,
            sending: None,
        }));
        cx.recv_once(sock, key * 2);
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        let key = (token / 2) as usize;
        let Some(conn) = self.conns[key].as_mut() else {
            return;
        };
        match completion {
            Completion::Recv(Ok(Some(buf)), more) => {
                assert!(!more, "a single receive ends with its buffer");
                cx.send(conn.sock, &buf, token | 1);
                conn.sending = Some(buf);
            }
            Completion::Sent(Ok(n)) => {
                let mut buf = conn.sending.take().unwrap();
                buf.advance(n);
                if buf.is_empty() {
                    cx.release(buf);
                    cx.recv_once(conn.sock, key as u64 * 2);
                } else {
                    cx.send(conn.sock, &buf, token);
                    conn.sending = Some(buf);
                }
            }
            Completion::Done(_) => {}
            // EOF or an error. Closes.
            _ => {
                if let Some(buf) = conn.sending.take() {
                    cx.release(buf);
                }
                cx.close(conn.sock, key as u64 * 2);
                self.conns[key] = None;
            }
        }
    }
}

#[test]
fn echoes_large_payloads_on_many_connections() {
    let runtime = Builder::new()
        .threads(2)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Echo { conns: Vec::new() })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    let clients: Vec<_> = (0..CLIENTS)
        .map(|seed| {
            thread::spawn(move || {
                let payload: Vec<u8> = (0..LEN).map(|i| ((i + seed) % 251) as u8).collect();
                let mut stream = connect(addr);
                bound_buffers(&stream);
                let mut reader = stream.try_clone().unwrap();
                let expected = payload.clone();
                let reading = thread::spawn(move || {
                    let mut echoed = vec![0; LEN];
                    reader.read_exact(&mut echoed).unwrap();
                    echoed
                });
                stream.write_all(&payload).unwrap();
                let echoed = reading.join().unwrap();
                assert!(echoed == expected, "echo differs");
                // On close, the handler gets EOF and closes. Reads after that return 0.
                stream.shutdown(std::net::Shutdown::Write).unwrap();
                stream.set_read_timeout(Some(TIMEOUT)).unwrap();
                assert_eq!(stream.read(&mut [0; 1]).unwrap(), 0);
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
    runtime.stop();
    runtime.join().unwrap();
}

/// B-8. The defect it catches: when the buffer size is not the default, the range of received bytes or the range
/// to send disagrees with the buffer size, and bytes are lost or changed. It gets 1 MiB back with 16 KiB, 64 KiB,
/// and 256 KiB buffers (`read_size` is not set, so it is `max(64 KiB, buffer_size)`).
#[test]
fn echoes_one_mebibyte_at_every_buffer_size() {
    for size in [16 << 10, 64 << 10, 256 << 10] {
        let runtime = Builder::new()
            .threads(1)
            .buffer_size(size)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(|_cx| Echo { conns: Vec::new() })
            .unwrap();
        let payload = payload(LEN);
        let mut stream = connect(runtime.local_addrs()[0]);
        bound_buffers(&stream);
        let mut reader = stream.try_clone().unwrap();
        let reading = thread::spawn(move || {
            let mut echoed = vec![0; LEN];
            reader.read_exact(&mut echoed).unwrap();
            echoed
        });
        stream.write_all(&payload).unwrap();
        let echoed = reading.join().unwrap();
        assert!(echoed == payload, "echo differs at buffer size {size}");
        drop(stream);
        runtime.stop();
        runtime.join().unwrap();
    }
}

// The thread count of the moved tests.
const THREADS: usize = 3;

fn start(event_capacity: usize) -> (Runtime<()>, SocketAddr) {
    let runtime = Builder::new()
        .threads(THREADS)
        .event_capacity(event_capacity)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(|_cx| Echo { conns: Vec::new() })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    (runtime, addr)
}

// Pseudo-random bytes that come out the same in every test run (xorshift).
fn payload(len: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

#[test]
fn small_messages_round_trip_on_every_thread() {
    let (runtime, addr) = start(1024);
    // Connections are assigned to threads in turn, so twice the thread count passes through every thread twice.
    let mut clients: Vec<_> = (0..2 * THREADS).map(|_| connect(addr)).collect();
    for round in 0..3 {
        for (i, client) in clients.iter_mut().enumerate() {
            let message = format!("round {round} client {i}");
            client.write_all(message.as_bytes()).unwrap();
            let mut reply = vec![0; message.len()];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(reply, message.as_bytes());
        }
    }
    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn half_closed_client_still_receives_the_rest() {
    const LEN: usize = 1024 * 1024;
    let (runtime, addr) = start(1024);
    let sent = payload(LEN);

    // Two threads share one socket. It is not split by cloning (`try_clone`). On Windows a socket cloned right
    // after the connection is established can be treated as not yet connected, and shutting down sending on it
    // can fail with an error (WSAENOTCONN).
    let client = connect(addr);
    bound_buffers(&client);
    let received = thread::scope(|scope| {
        scope.spawn(|| {
            (&client).write_all(&sent).unwrap();
            // Ends only the send side. The receive side stays open.
            client.shutdown(Shutdown::Write).unwrap();
        });
        // The server closes only after sending back everything it received, so reading to the end (EOF) must
        // yield everything sent.
        let mut received = Vec::new();
        (&client).read_to_end(&mut received).unwrap();
        received
    });

    assert_eq!(received.len(), sent.len());
    assert!(
        received == sent,
        "echoed payload differs from what was sent"
    );
    runtime.stop();
    runtime.join().unwrap();
}

#[test]
fn events_beyond_the_buffer_capacity_are_not_lost() {
    // With an event buffer of one, only one event is received per round. The rest must be received in later
    // rounds.
    let (runtime, addr) = start(1);
    let mut clients: Vec<_> = (0..4 * THREADS).map(|_| connect(addr)).collect();
    // Writes to every connection first so events pile up at once, then reads the replies.
    for (i, client) in clients.iter_mut().enumerate() {
        client
            .write_all(format!("client {i:02}").as_bytes())
            .unwrap();
    }
    for (i, client) in clients.iter_mut().enumerate() {
        let mut reply = [0; 9];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(reply, format!("client {i:02}").as_bytes());
    }
    drop(clients);
    runtime.stop();
    runtime.join().unwrap();
}
