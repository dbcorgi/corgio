//! 런타임 테스트가 함께 쓰는 핸들러와 도우미.
//!
//! [`Tester`]는 받은 것을 모두 테스트 스레드에 [`Seen`]으로 알리는 핸들러다. 런타임 스레드에서 할 일은 메시지
//! [`Job`]에 실어 보낸다. 받은 버퍼는 바이트를 복사해 알린 뒤 곧바로 돌려주고, 보낸 버퍼는 `Sent`가 오면
//! 돌려준다.
//!
//! 같은 테스트를 두 길로 돌린다. 런타임은 [`builder`]로 띄우고, 길은 환경 변수 `CORGIO_TEST_IO`(`poll`,
//! `uring`, `auto`, 없으면 `auto`)로 고른다. `CORGIO_TEST_REQUIRE_URING=1`이면 io_uring 길로 돌았는지 단언한다
//! ([`check_io`]).

#![allow(dead_code)]

use corgio::{Buf, Completion, Context, Handler, Sock};
use corgio::{Builder, Io, Runtime, TimerId};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Duration;

/// 런타임이 답하지 않을 때 테스트가 멈춰 서지 않고 실패하게 하는 제한 시간.
pub const TIMEOUT: Duration = Duration::from_secs(10);

/// 테스트가 고른 길(`CORGIO_TEST_IO`). 그 밖의 값이면 패닉한다.
pub fn test_io() -> Io {
    match std::env::var("CORGIO_TEST_IO").as_deref() {
        Err(_) | Ok("auto") => Io::Auto,
        Ok("poll") => Io::Poll,
        Ok("uring") => Io::Uring,
        Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
    }
}

/// io_uring 길로 돌아야 하는가(`CORGIO_TEST_REQUIRE_URING=1`).
pub fn require_uring() -> bool {
    std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1")
}

/// 테스트가 고른 길로 설정한 [`Builder`].
pub fn builder() -> Builder {
    Builder::new().io(test_io())
}

/// 런타임이 테스트가 요구한 길로 도는지 단언한다.
pub fn check_io<M>(runtime: &Runtime<M>) {
    if require_uring() {
        assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
    }
    if test_io() == Io::Poll {
        assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
    }
}

/// 런타임 스레드에서 돌릴 일.
pub struct Job(pub Box<Work>);

/// [`Job`]이 싣는 일.
pub type Work = dyn for<'a> FnOnce(&mut Tester, &mut Context<'a, Job>) + Send;

/// 핸들러가 본 것.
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
    /// 보내는 중인 버퍼와 그 토큰.
    pub sending: Vec<(u64, Buf)>,
    /// 테스트가 쥐고 있는 버퍼.
    pub held: Vec<Buf>,
    /// `after_completions`를 알릴까.
    pub after: bool,
    /// 받기 완료를 알린 뒤 그 완료 안에서 부를 일(토큰, 데이터가 실렸는가). 런타임 스레드에서 넣는다.
    pub react: Option<Box<React>>,
    /// 이 토큰의 받은 버퍼는 돌려주지 않고 `held`에 쥔다(바이트는 그대로 알린다).
    pub keep: Option<u64>,
}

/// [`Tester::react`]의 일.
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

/// `bytes`를 새 버퍼에 담아 보낸다. 버퍼는 `Sent`가 오면 돌려준다.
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
    /// 리슨 소켓 하나와 스레드 `threads`개로 띄운다.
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

    /// poll 길로 띄운다. 길에 따라 달라지는 것을 보는 poll 전용 테스트가 쓴다.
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

    /// `thread`번 스레드에서 `f`를 돌리고 그 값을 받아 온다.
    pub fn call<R: Send + 'static>(
        &self,
        thread: usize,
        f: impl FnOnce(&mut Tester, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        self.post(thread, move |t, cx| reply.send(f(t, cx)).unwrap());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// `thread`번 스레드에서 `f`를 돌린다. 끝나기를 기다리지 않는다.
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

    /// 핸들러가 본 다음 것.
    pub fn next(&self) -> Seen {
        self.seen.recv_timeout(TIMEOUT).unwrap()
    }

    /// 잠깐 기다려도 핸들러가 본 것이 없는지 본다.
    pub fn quiet(&self, wait: Duration) -> Option<Seen> {
        self.seen.recv_timeout(wait).ok()
    }

    /// 클라이언트로 연결하고, 런타임이 받은 그 연결의 번호를 받아 온다.
    pub fn accept(&self) -> (TcpStream, Sock) {
        let client = connect(self.addr());
        match self.next() {
            Seen::Accepted(sock) => (client, sock),
            other => panic!("expected an accepted connection, got {other:?}"),
        }
    }

    /// 받기 완료들을 `more`가 거짓인 것까지 모은다. 받은 바이트와 마지막 결과를 돌려준다.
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

/// 런타임에 연결한다. 연결, 읽기, 쓰기에 모두 제한 시간이 걸려 있다.
pub fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();
    stream
}

/// 오류가 취소(`ECANCELED`, Windows에서는 `ERROR_OPERATION_ABORTED`)인가.
pub fn is_canceled(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ECANCELED;
    #[cfg(windows)]
    let code = windows_sys::Win32::Foundation::ERROR_OPERATION_ABORTED as i32;
    error.raw_os_error() == Some(code)
}

/// 오류가 버퍼 부족(`ENOBUFS`, Windows에서는 `WSAENOBUFS`)인가.
pub fn is_no_buffers(error: &io::Error) -> bool {
    #[cfg(unix)]
    let code = libc::ENOBUFS;
    #[cfg(windows)]
    let code = windows_sys::Win32::Networking::WinSock::WSAENOBUFS;
    error.raw_os_error() == Some(code)
}

/// 기대한 완료인지 본다.
pub fn expect_done(seen: Seen, token: u64) -> io::Result<()> {
    match seen {
        Seen::Done(t, result) if t == token => result,
        other => panic!("expected Done for token {token}, got {other:?}"),
    }
}
