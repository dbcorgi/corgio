//! The handler and helpers the runtime tests share.
//!
//! [`Tester`] is a handler that reports everything it receives to the test thread as [`Seen`]. Work to do on a
//! runtime thread is sent in a [`Job`] message. A received buffer is reported with its bytes copied and then
//! returned right away; a sent buffer is returned when `Sent` arrives.
//!
//! The same tests run on both paths. The runtime is started with [`builder`], and the path is chosen by the
//! environment variable `CORGIO_TEST_IO` (`poll`, `uring`, `auto`; `auto` if unset). With
//! `CORGIO_TEST_REQUIRE_URING=1` the tests assert that they ran on the io_uring path ([`check_io`]).

#![allow(dead_code)]

use corgio::{Buf, Completion, Context, Handler, Sock};
use corgio::{Builder, Io, Runtime, TimerId};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

/// The time limit that makes a test fail instead of hanging when the runtime does not answer.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// The path the test chose (`CORGIO_TEST_IO`). Panics on any other value.
pub fn test_io() -> Io {
    match std::env::var("CORGIO_TEST_IO").as_deref() {
        Err(_) | Ok("auto") => Io::Auto,
        Ok("poll") => Io::Poll,
        Ok("uring") => Io::Uring,
        Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
    }
}

/// Whether the tests must run on the io_uring path (`CORGIO_TEST_REQUIRE_URING=1`).
pub fn require_uring() -> bool {
    std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1")
}

/// A [`Builder`] set to the path the test chose.
pub fn builder() -> Builder {
    Builder::new().io(test_io())
}

/// Asserts that the runtime runs on the path the test requires.
pub fn check_io<M>(runtime: &Runtime<M>) {
    if require_uring() {
        assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
    }
    if test_io() == Io::Poll {
        assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
    }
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
    Done(u64, io::Result<()>),
    After,
    Timer(usize),
}

pub struct Tester {
    pub seen: Sender<Seen>,
    /// Buffers being sent, and their tokens.
    pub sending: Vec<(u64, Buf)>,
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
            Completion::Sent(result) => {
                if let Some(at) = self.sending.iter().position(|(t, _)| *t == token) {
                    let (_, buf) = self.sending.swap_remove(at);
                    cx.release(buf);
                }
                Seen::Sent(token, result)
            }
            Completion::Done(result) => Seen::Done(token, result),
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
            builder()
                .threads(threads)
                .listen("127.0.0.1:0".parse().unwrap()),
        )
    }

    pub fn with(builder: Builder) -> Server {
        let server = Server::launch(builder);
        check_io(&server.runtime);
        server
    }

    /// Starts on the poll path. Used by poll-only tests that check what differs by path.
    pub fn with_poll(builder: Builder) -> Server {
        Server::launch(builder.io(Io::Poll))
    }

    fn launch(builder: Builder) -> Server {
        let (seen, seen_rx) = mpsc::channel();
        let runtime = builder
            .start(move |_cx| Tester {
                seen: seen.clone(),
                sending: Vec::new(),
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

/// Whether the error is a lack of buffers (`ENOBUFS`, `WSAENOBUFS` on Windows).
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
