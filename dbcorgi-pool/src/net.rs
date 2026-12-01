//! 듣기 소켓: 연결을 받아 스레드에 나눠 준다.

use crate::handle::Mail;
use crate::handler::{Context, Handler};
use crate::sources::Id;
use mio::net::{TcpListener, TcpStream};
use mio::{Interest, Registry};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};

// 듣기 소켓이 한 차례에 받는 연결 수의 상한. 연결이 몰려와도 같은 스레드의 다른 일이 굶지 않게 한다.
const ACCEPT_BATCH: usize = 64;

/// `listener`번 듣기 소켓을 맡을 스레드. 듣기 소켓이 여럿이면 스레드에 돌아가며 놓인다.
pub(crate) fn home(listener: usize, threads: usize) -> usize {
    listener % threads
}

/// 런타임이 `sequence`번째(0부터)로 받은 연결을 맡을 스레드. 나누는 규칙은 여기 한 곳에만 있다.
fn assign(sequence: usize, threads: usize) -> usize {
    sequence % threads
}

pub(crate) struct Listener {
    // Builder::listen을 부른 순서.
    index: usize,
    inner: TcpListener,
}

impl Listener {
    /// 주소에 묶어 듣기 시작한다. 소켓은 논블로킹이다.
    pub(crate) fn bind(index: usize, addr: SocketAddr) -> io::Result<Listener> {
        Ok(Listener {
            index,
            inner: TcpListener::bind(addr)?,
        })
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    pub(crate) fn raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }

    pub(crate) fn register(&mut self, registry: &Registry, id: Id) -> io::Result<()> {
        registry.register(&mut self.inner, id.token(), Interest::READABLE)
    }

    /// 듣기 소켓의 한 차례. 받을 연결이 없을 때까지(WouldBlock) 받되, 상한만큼 받았으면 다음 차례를
    /// 청하고 물러난다. 받은 연결은 맡을 스레드를 정해, 이 스레드 것이면 바로 핸들러에 주고 아니면
    /// 그 스레드의 우편함에 넣는다.
    pub(crate) fn turn<H: Handler>(
        &self,
        id: Id,
        handler: &mut H,
        cx: &mut Context<'_, H::Message>,
    ) {
        for _ in 0..ACCEPT_BATCH {
            match self.inner.accept() {
                Ok((stream, peer)) => {
                    let thread = assign(cx.handle.next_accepted(), cx.threads());
                    if thread == cx.thread {
                        deliver(handler, cx, self.index, stream, peer);
                    } else {
                        // 맡을 스레드가 이미 끝났으면(런타임이 멈추는 중) 연결은 돌아와 여기서 닫힌다.
                        let _ = cx.handle.post(
                            thread,
                            Mail::Accepted {
                                listener: self.index,
                                stream,
                                peer,
                            },
                        );
                    }
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => return,
                // 신호로 끊긴 호출은 다시 부르고, 받기 전에 상대가 끊은 연결은 건너뛴다.
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::ConnectionAborted => {}
                // 그 밖의 오류(파일 디스크립터 부족 등)는 곧바로 다시 불러도 같은 결과일 수 있다.
                // 핸들러에 알리고 다음 연결 소식을 기다린다.
                Err(error) => return handler.accept_error(cx, self.index, error),
            }
        }
        cx.request_turn(id);
    }
}

/// 받은 연결을 그것을 맡은 스레드의 핸들러에 준다. `mio`가 받은 연결은 처음부터 논블로킹이라
/// 여기서는 `TCP_NODELAY`만 켠다.
pub(crate) fn deliver<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listener: usize,
    stream: TcpStream,
    peer: SocketAddr,
) {
    match stream.set_nodelay(true) {
        Ok(()) => handler.accepted(cx, listener, stream, peer),
        Err(error) => handler.accept_error(cx, listener, error),
    }
}
