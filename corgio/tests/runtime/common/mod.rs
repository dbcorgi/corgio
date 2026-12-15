//! The handler and helpers the runtime tests share.
//!
//! [`Tester`] is a handler that reports everything it receives to the test thread as [`Seen`]. Work to do on a
//! runtime thread is sent in a [`Job`] message. A received buffer is reported with its bytes copied and then
//! returned right away; a sent buffer is returned when `Sent` arrives.

#![allow(dead_code)]

use corgio::{Buf, BufferStats, Completion, Context, FileId, Handler, Sock};
use corgio::{Builder, Runtime, TimerId};
use socket2::SockRef;
use std::any::Any;
use std::io;
use std::mem::MaybeUninit;
use std::net::{SocketAddr, TcpStream};
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

/// The time limit that makes a test fail instead of hanging when the runtime does not answer.
pub const TIMEOUT: Duration = Duration::from_secs(10);

// The panic message.
fn message(payload: Box<dyn Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(text) => *text,
        Err(payload) => payload
            .downcast::<&str>()
            .map(|text| text.to_string())
            .unwrap_or_default(),
    }
}

/// Waits for the runtime to end with a panic on one of its threads and fetches the panic message. `join` waits on
/// another thread. If no panic occurs and the runtime does not end, the test does not hang but fails with "join did
/// not return".
pub fn runtime_panic<M: Send + 'static>(runtime: Runtime<M>) -> String {
    let (joined, join) = mpsc::channel();
    thread::spawn(move || {
        let result = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
        let _ = joined.send(result.map_err(message));
    });
    let joined = join
        .recv_timeout(TIMEOUT)
        .expect("join did not return: the runtime did not panic");
    joined.expect_err("the panic reaches join")
}

/// Work to run on a runtime thread.
pub struct Job(pub Box<Work>);

/// The work a [`Job`] carries.
pub type Work = dyn for<'a> FnOnce(&mut Tester, &mut Context<'a, Job>) + Send;

/// What the handler saw.
#[derive(Debug)]
pub enum Seen {
    Accepted(Sock),
    AcceptError(io::Error),
    Recv(u64, io::Result<Option<Vec<u8>>>, bool),
    Sent(u64, io::Result<usize>),
    Returned(u64, io::Result<usize>, Vec<u8>),
    Opened(u64, io::Result<FileId>),
    Written(u64, io::Result<usize>, Vec<u8>),
    Read(u64, io::Result<usize>, Vec<u8>),
    Synced(u64, io::Result<()>),
    Stat(u64, io::Result<Box<std::fs::Metadata>>),
    Done(u64, io::Result<()>),
    After,
    Timer(usize),
}

pub struct Tester {
    pub seen: Sender<Seen>,
    /// Buffers being sent, and their tokens.
    pub sending: Vec<(u64, Buf)>,
    /// Output for tests that drive the queue across completions.
    pub queue: corgio::SendQueue,
    /// Buffers the test holds.
    pub held: Vec<Buf>,
    /// Whether to report `after_completions`.
    pub after: bool,
    /// Work to call inside a receive completion after reporting it (token, whether it carried data). Set on the
    /// runtime thread.
    pub react: Option<Box<React>>,
    /// Received buffers for this token are not returned but held in `held` (the bytes are still reported).
    pub keep: Option<u64>,
}

/// The work of [`Tester::react`].
pub type React = dyn FnMut(&mut Context<'_, Job>, u64, bool);

impl Handler for Tester {
    type Message = Job;

    fn accepted(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
        self.seen.send(Seen::Accepted(sock)).unwrap();
    }

    fn accept_error(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, error: io::Error) {
        self.seen.send(Seen::AcceptError(error)).unwrap();
    }

    fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
        let received = match &completion {
            Completion::Recv(result, _) => Some(matches!(result, Ok(Some(_)))),
            _ => None,
        };
        let seen = match completion {
            Completion::Recv(result, more) => {
                let result = result.map(|buf| {
                    buf.map(|buf| {
                        let bytes = cx.bytes(&buf).to_vec();
                        if self.keep == Some(token) {
                            self.held.push(buf);
                        } else {
                            cx.release(buf);
                        }
                        bytes
                    })
                });
                Seen::Recv(token, result, more)
            }
            Completion::Sent(result, Some(bytes)) => Seen::Returned(token, result, bytes),
            Completion::Sent(result, None) => {
                if let Some(at) = self.sending.iter().position(|(t, _)| *t == token) {
                    let (_, buf) = self.sending.swap_remove(at);
                    cx.release(buf);
                }
                Seen::Sent(token, result)
            }
            Completion::Opened(result) => Seen::Opened(token, result),
            Completion::Written(result, bytes) => Seen::Written(token, result, bytes),
            Completion::Read(result, buffer) => Seen::Read(token, result, buffer),
            Completion::Synced(result) => Seen::Synced(token, result),
            Completion::Stat(result) => Seen::Stat(token, result),
            Completion::Done(result) => Seen::Done(token, result),
            other => panic!("unexpected completion: {other:?}"),
        };
        self.seen.send(seen).unwrap();
        if let (Some(data), Some(react)) = (received, self.react.as_mut()) {
            react(cx, token, data);
        }
    }

    fn after_completions(&mut self, _cx: &mut Context<'_, Job>) {
        if self.after {
            self.seen.send(Seen::After).unwrap();
        }
    }

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Job>, _timer: TimerId, data: usize) {
        self.seen.send(Seen::Timer(data)).unwrap();
    }
}

/// Puts `bytes` into a new buffer and sends it. The buffer is returned when `Sent` arrives.
pub fn send_bytes(t: &mut Tester, cx: &mut Context<'_, Job>, sock: Sock, bytes: &[u8], token: u64) {
    let mut buf = cx.alloc().expect("a free buffer");
    cx.spare(&mut buf)[..bytes.len()].copy_from_slice(bytes);
    buf.fill(bytes.len());
    cx.send(sock, &buf, token);
    t.sending.push((token, buf));
}

pub struct Server {
    pub runtime: Runtime<Job>,
    pub seen: Receiver<Seen>,
}

impl Server {
    /// Starts with one listening socket and `threads` threads.
    pub fn start(threads: usize) -> Server {
        Server::with(
            Builder::new()
                .threads(threads)
                .listen("127.0.0.1:0".parse().unwrap()),
        )
    }

    pub fn with(builder: Builder) -> Server {
        let (seen, seen_rx) = mpsc::channel();
        let runtime = builder
            .start(move |_cx| Tester {
                seen: seen.clone(),
                sending: Vec::new(),
                queue: corgio::SendQueue::new(),
                held: Vec::new(),
                after: false,
                react: None,
                keep: None,
            })
            .unwrap();
        Server {
            runtime,
            seen: seen_rx,
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.runtime.local_addrs()[0]
    }

    /// Runs `f` on thread `thread` and fetches its value.
    pub fn call<R: Send + 'static>(
        &self,
        thread: usize,
        f: impl FnOnce(&mut Tester, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        self.post(thread, move |t, cx| reply.send(f(t, cx)).unwrap());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// Runs `f` on thread `thread`. Does not wait for it to finish.
    pub fn post(
        &self,
        thread: usize,
        f: impl FnOnce(&mut Tester, &mut Context<'_, Job>) + Send + 'static,
    ) {
        if self
            .runtime
            .handle()
            .send(thread, Job(Box::new(f)))
            .is_err()
        {
            panic!("the runtime thread has stopped");
        }
    }

    /// The next thing the handler saw.
    pub fn next(&self) -> Seen {
        self.seen.recv_timeout(TIMEOUT).unwrap()
    }

    /// Checks that the handler sees nothing even after a short wait.
    pub fn quiet(&self, wait: Duration) -> Option<Seen> {
        self.seen.recv_timeout(wait).ok()
    }

    /// Connects as a client and fetches the number the runtime gave that accepted connection.
    pub fn accept(&self) -> (TcpStream, Sock) {
        let client = connect(self.addr());
        match self.next() {
            Seen::Accepted(sock) => (client, sock),
            other => panic!("expected an accepted connection, got {other:?}"),
        }
    }

    /// Collects receive completions up to the one whose `more` is false. Returns the received bytes and the last
    /// result.
    pub fn drain_recv(&self, token: u64) -> (Vec<u8>, io::Result<Option<Vec<u8>>>) {
        let mut bytes = Vec::new();
        loop {
            match self.next() {
                Seen::Recv(t, Ok(Some(data)), true) if t == token => bytes.extend(data),
                Seen::Recv(t, last, false) if t == token => {
                    if let Ok(Some(data)) = &last {
                        bytes.extend(data);
                    }
                    return (bytes, last);
                }
                other => panic!("expected a receive for token {token}, got {other:?}"),
            }
        }
    }
}

/// Connects to the runtime. Connecting, reading, and writing all have a time limit.
pub fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

/// Whether the error is a cancellation (`ECANCELED`, `ERROR_OPERATION_ABORTED` on Windows).
pub fn is_canceled(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ECANCELED;
    #[cfg(windows)]
    let code = windows_sys::Win32::Foundation::ERROR_OPERATION_ABORTED as i32;
    error.raw_os_error() == Some(code)
}

/// Whether the error is a lack of socket buffer memory (`ENOBUFS`, `WSAENOBUFS` on Windows).
pub fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = windows_sys::Win32::Networking::WinSock::WSAENOBUFS;
    error.raw_os_error() == Some(code)
}

/// Checks that it is the expected completion.
pub fn expect_done(seen: Seen, token: u64) -> io::Result<()> {
    match seen {
        Seen::Done(t, result) if t == token => result,
        other => panic!("expected Done for token {token}, got {other:?}"),
    }
}

/// Waits until `waiting` receives wait for buffers on thread 0, and returns the thread's buffer metrics then.
pub fn wait_for_waiting(server: &Server, waiting: usize) -> BufferStats {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let stats = server.call(0, |_t, cx| cx.buffer_stats());
        if stats.waiting == waiting {
            return stats;
        }
        assert!(Instant::now() < deadline, "{stats:?}");
        thread::sleep(Duration::from_millis(5));
    }
}

/// Takes every free buffer of the thread into `held`.
pub fn hold_all(t: &mut Tester, cx: &mut Context<'_, Job>) {
    while let Some(buf) = cx.alloc() {
        t.held.push(buf);
    }
}

/// Waits until the socket `sock` of thread 0 holds at least `want` unread bytes, or, with `want` 0, until it
/// holds the peer's end and nothing before it, and until the thread knows it. It looks with `peek`, so nothing is
/// taken out. The thread learns of the bytes only from Poll, and it can take several messages in one round, so
/// seeing the bytes is not enough: a receive armed in the same round as the `peek` would read a round later
/// ([`pass_poll`]).
pub fn wait_in_socket(server: &Server, sock: Sock, want: usize) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let ready = server.call(0, move |_t, cx| {
            let mut buf = vec![MaybeUninit::<u8>::uninit(); want.max(1)];
            match SockRef::from(&cx.socket(sock).unwrap()).peek(&mut buf) {
                Ok(n) if want == 0 => n == 0,
                Ok(n) => n >= want,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => false,
                Err(e) => panic!("peek: {e}"),
            }
        });
        if ready {
            return pass_poll(server);
        }
        assert!(Instant::now() < deadline, "the bytes never arrived");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Waits until thread 0 has been through Poll once more, so that it has taken every socket event that had
/// happened by now. It asks for a turn and waits for the round of that turn, which starts with Poll. Nothing else
/// the handler reports may be on its way, and the test must not have turned on [`Tester::after`].
pub fn pass_poll(server: &Server) {
    server.call(0, |t, cx| {
        assert!(
            !t.after,
            "pass_poll while the test reports after_completions"
        );
        t.after = true;
        cx.request_turn();
    });
    // The round of the message above, then the round of the turn.
    for _ in 0..2 {
        match server.next() {
            Seen::After => {}
            other => panic!("expected the end of a round, got {other:?}"),
        }
    }
    server.call(0, |t, _cx| t.after = false);
}
