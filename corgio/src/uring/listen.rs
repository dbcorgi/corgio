//! io_uring 길의 리슨: 스레드마다 SO_REUSEPORT 리슨 소켓을 열고 multishot accept를 건다. 커널이 들어오는
//! 연결을 그 소켓들에 나누므로 `Balance`를 쓰지 않고, 연결을 다른 스레드로 넘기지도 않는다.

use super::socks::Socks;
use crate::handler::{Backend, Context, Handler};
use crate::listen::{is_per_connection, ACCEPT_RETRY_DELAY};
use crate::timers::{self, Owner};
use socket2::{Domain, Socket, Type};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};

/// 주소마다 스레드 수만큼 리슨 소켓을 연다. 돌려주는 첫째 값은 스레드마다의 리슨 소켓 목록(`Builder::listen`
/// 순서)이고, 둘째 값은 주소마다 실제로 묶인 주소다. 포트 0이면 첫 소켓에 커널이 고른 포트를 나머지 스레드도
/// 쓴다. 열지 못하면 `listen <주소>: <이유>`인 오류다.
pub(crate) fn open(
    addrs: &[SocketAddr],
    threads: usize,
) -> io::Result<(Vec<Vec<TcpListener>>, Vec<SocketAddr>)> {
    let mut listeners: Vec<Vec<TcpListener>> = (0..threads).map(|_| Vec::new()).collect();
    let mut local_addrs = Vec::with_capacity(addrs.len());
    for &addr in addrs {
        let listen_error = |e: io::Error| io::Error::new(e.kind(), format!("listen {addr}: {e}"));
        let first = listener(addr).map_err(listen_error)?;
        let local = first.local_addr().map_err(listen_error)?;
        listeners[0].push(first);
        for sockets in &mut listeners[1..] {
            sockets.push(listener(local).map_err(listen_error)?);
        }
        local_addrs.push(local);
    }
    Ok((listeners, local_addrs))
}

/// SO_REUSEPORT 리슨 소켓 하나(논블로킹, `CLOEXEC`). 같은 주소에 스레드 수만큼 열면 커널이 들어오는 연결을 그
/// 소켓들에 나눈다.
fn listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(
        Domain::for_address(addr),
        Type::STREAM.nonblocking().cloexec(),
        None,
    )?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    Ok(socket.into())
}

fn socks<'c, M>(cx: &'c mut Context<'_, M>) -> &'c mut Socks {
    match &mut cx.backend {
        Backend::Uring(socks) => socks,
        Backend::Poll(_) => unreachable!("the io_uring socket table on the poll path"),
    }
}

/// 리슨 소켓 `at`의 multishot accept를 다시 건다.
pub(crate) fn rearm<M>(cx: &mut Context<'_, M>, listeners: &[TcpListener], at: usize) {
    #[cfg(test)]
    super::run::ACCEPT_REARMS.with(|count| count.set(count.get() + 1));
    socks(cx).accept(at, listeners[at].as_raw_fd());
}

/// accept 완료 하나. 새 연결이면 `TCP_NODELAY`를 켜고 표에 넣어 핸들러에 준다. 연결 하나에 그치는 오류면
/// 건너뛴다. 그 밖의 오류는 핸들러에 알리고, multishot이 끝났으면 0.5초 뒤에 다시 건다(poll 길과 같은 값).
/// 오류 없이 multishot이 끝났으면 곧바로 다시 건다. 핸들러를 불렀으면 `true`다.
pub(crate) fn on_accept<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listeners: &[TcpListener],
    at: usize,
    result: i32,
    more: bool,
) -> bool {
    if result >= 0 {
        if !more {
            rearm(cx, listeners, at);
        }
        // SAFETY: 커널이 이 프로세스에 새로 연 fd이고(accept의 결과), 다른 곳에서 쓰거나 닫지 않는다.
        let stream = unsafe { TcpStream::from_raw_fd(result) };
        match stream.set_nodelay(true) {
            Ok(()) => {
                let sock = socks(cx).adopt(stream);
                handler.accepted(cx, at, sock);
            }
            Err(error) => handler.accept_error(cx, at, error),
        }
        return true;
    }
    let error = io::Error::from_raw_os_error(-result);
    if is_per_connection(&error) {
        if !more {
            rearm(cx, listeners, at);
        }
        return false;
    }
    if !more {
        let retry_at = timers::now() + ACCEPT_RETRY_DELAY;
        cx.timers.set(Some(retry_at), Owner::ListenRetry(at));
    }
    handler.accept_error(cx, at, error);
    true
}
