//! After failing to accept a connection for lack of file descriptors, the runtime pauses briefly and then
//! retries accepting on its own, even if no new connection arrives.
//!
//! What happens to the connection that failed to be accepted differs by OS. Linux leaves the connection in the
//! backlog queue, so all connections are accepted once descriptors become available. macOS takes the connection
//! off the backlog queue before getting a descriptor, and closes the connection if it cannot get one (accept in
//! xnu `bsd/kern/uipc_syscalls.c`: "Don't put this back on the socket like we used to, that just causes the
//! client to spin. Drop the socket."). So on macOS one connection is dropped for each failed accept, and the
//! rest left in the backlog queue are accepted. Either way, if the runtime does not retry accepting on its own,
//! the remaining connections are never accepted.
//!
//! This test lowers the process's file descriptor limit. Each test file runs in its own process, so this file
//! holds only one test to keep the effect from spreading to other tests.

// Unix only. Windows has no socket handle limit a process can lower for itself, so a test cannot create a
// situation where accepting fails for lack of resources. The pause-and-retry path (the retry timer) is
// OS-independent code, so this test on Linux and macOS covers it, and the tests in `src/listen.rs` check which
// errors lead to a pause on Windows.
#![cfg(unix)]

use corgio::{Buf, Builder, Completion, Context, Handler, Io, Sock};
use std::fs::File;
use std::io::{self, ErrorKind, Read};
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);

// The number of connections to pile up in the backlog queue. On macOS it drops by one with each failed accept,
// so it is generous.
const CLIENTS: usize = 16;

// A bit added to the token of a close request. It does not overlap with send tokens (connection slots).
const CLOSE: u64 = 1 << 40;

// A handler that sends a greeting to each connection it gets and closes it. It reports accept errors to the
// test, and replies when it receives a message.
struct Greeter {
    errors: mpsc::Sender<io::Error>,
    replies: mpsc::Sender<()>,
    // Connections that are sending and their buffers. The slot number is the send token.
    sending: Vec<Option<(Sock, Buf)>>,
}

impl Handler for Greeter {
    type Message = ();

    fn accepted(&mut self, cx: &mut Context<'_, ()>, _listener: usize, sock: Sock) {
        let mut buf = cx.alloc().expect("a free buffer");
        cx.spare(&mut buf)[..2].copy_from_slice(b"hi");
        buf.fill(2);
        let token = self.sending.len() as u64;
        cx.send(sock, &buf, token);
        self.sending.push(Some((sock, buf)));
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, ()>, listener: usize, error: io::Error) {
        assert_eq!(listener, 0);
        self.errors.send(error).unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, ()>, token: u64, completion: Completion) {
        if token & CLOSE != 0 {
            return;
        }
        let (sock, buf) = self.sending[token as usize].take().unwrap();
        let Completion::Sent(result) = completion else {
            panic!("expected Sent, got {completion:?}");
        };
        assert_eq!(result.unwrap(), 2);
        cx.release(buf);
        cx.close(sock, token | CLOSE);
    }

    fn message(&mut self, _cx: &mut Context<'_, ()>, _ping: ()) {
        self.replies.send(()).unwrap();
    }
}

// Connects to the runtime. Connecting, reading, and writing all have a timeout, and a call that exceeds it ends
// with an error.
fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

// Lowers the limit (soft limit) on the number of file descriptors this process can keep open.
fn lower_fd_limit(limit: libc::rlim_t) {
    let mut current = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit only writes values into the struct it is given, and the pointer points to a live local
    // variable.
    let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut current) };
    assert_eq!(read, 0);
    current.rlim_cur = limit.min(current.rlim_max);
    // SAFETY: setrlimit only reads the struct it is given, and the pointer points to a live local variable.
    let written = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &current) };
    assert_eq!(written, 0);
}

// How a connection ended, as seen by the client.
#[derive(Debug, PartialEq)]
enum Outcome {
    // The runtime accepted it and sent a greeting.
    Greeted,
    // It was dropped without being accepted (the OS discarded it).
    Dropped,
}

fn outcome(mut client: TcpStream) -> Outcome {
    let mut reply = Vec::new();
    match client.read_to_end(&mut reply) {
        Ok(_) if reply == b"hi" => Outcome::Greeted,
        Ok(_) if reply.is_empty() => Outcome::Dropped,
        Err(error) if error.kind() == ErrorKind::ConnectionReset && reply.is_empty() => {
            Outcome::Dropped
        }
        // If nothing happened until the timeout, the connection stayed in the backlog queue without being
        // accepted.
        other => panic!("client saw {other:?} after {reply:?}"),
    }
}

#[test]
fn accepting_resumes_after_running_out_of_file_descriptors() {
    let (errors, error_reports) = mpsc::channel();
    let (replies, reply_reports) = mpsc::channel();
    // Poll only: io_uring's accept reads the file descriptor limit (RLIMIT_NOFILE) when the request is armed
    // (`accept->nofile` in the kernel's `io_accept_prep`). In this test, which lowers the limit after the runtime
    // arms the multishot accept, accepting keeps working with the old limit, so EMFILE does not occur.
    let runtime = Builder::new()
        .io(Io::Poll)
        .threads(1)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Greeter {
            errors: errors.clone(),
            replies: replies.clone(),
            sending: Vec::new(),
        })
        .unwrap();
    let addr = runtime.local_addrs()[0];
    // Waits until the thread starts running its loop. `start` returns before the thread is fully set up, and the
    // thread opens one more descriptor before entering the loop (a clone of the Poll registry). If the
    // descriptors are used up before that, the thread ends with an error on the spot.
    runtime.handle().send(0, ()).unwrap();
    reply_reports.recv_timeout(TIMEOUT).unwrap();

    // Holds descriptors aside for the client sockets, and uses up all the remaining descriptors.
    lower_fd_limit(64);
    let mut spares: Vec<File> = (0..CLIENTS)
        .map(|_| File::open("/dev/null").unwrap())
        .collect();
    let mut fillers = Vec::new();
    loop {
        match File::open("/dev/null") {
            Ok(file) => fillers.push(file),
            Err(error) => {
                assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                break;
            }
        }
    }
    // First puts only one connection in the backlog queue. It releases one held descriptor and creates the client
    // socket in its place, so the process has no descriptor left at the moment the connection enters the queue.
    let exhausted_at = Instant::now();
    let mut clients = Vec::with_capacity(CLIENTS);
    drop(spares.pop());
    clients.push(connect(addr));

    // The connection is in the backlog queue, but the runtime has no descriptor to accept it with.
    let error = error_reports.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(error.raw_os_error(), Some(libc::EMFILE));

    // The runtime now does not accept on this listening socket for 0.5 seconds. Meanwhile the rest of the
    // connections pile up in the backlog queue. This order must be kept. If it overlapped with the runtime's first
    // accept attempt, the runtime could accept a connection with the descriptor between releasing it and creating
    // the client socket.
    while let Some(spare) = spares.pop() {
        drop(spare);
        clients.push(connect(addr));
    }

    // While descriptors are short, it retries accepting only once every 0.5 seconds. It retries even if no new
    // connection arrives, but it does not spin and pour out errors either.
    thread::sleep(Duration::from_millis(1200));
    let retries = error_reports.try_iter().count();
    let at_most = (exhausted_at.elapsed().as_millis() / 500) as usize + 1;
    assert!((1..=at_most).contains(&retries), "{retries} retries");

    // Gives the descriptors back. There is no new connection and no new event on the listening socket. The
    // runtime must accept the queued connections on its own.
    drop(fillers);
    let outcomes: Vec<Outcome> = clients.into_iter().map(outcome).collect();
    let greeted = outcomes.iter().filter(|o| **o == Outcome::Greeted).count();
    let dropped = outcomes.len() - greeted;
    // It may have failed once more right before the descriptors were given back.
    let failures = 1 + retries + error_reports.try_iter().count();

    // On Linux a connection stays in the backlog queue even when accepting fails, so all are accepted.
    #[cfg(target_os = "linux")]
    assert_eq!((greeted, dropped), (CLIENTS, 0), "{failures} failures");
    // On macOS the OS closes one connection for each failed accept. Those must be the only connections the
    // runtime loses, and all the rest must be accepted (if a connection is neither accepted nor dropped, the
    // `outcome` above fails). That exactly one is dropped per failure is up to the OS, so it is not pinned as an
    // equality.
    #[cfg(target_os = "macos")]
    assert!(
        dropped <= failures,
        "{dropped} dropped, {failures} failures"
    );
    assert_eq!(greeted + dropped, CLIENTS);
    assert!(greeted >= 1);

    runtime.stop();
    runtime.join().unwrap();
}
