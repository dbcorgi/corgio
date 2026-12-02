//! TCP: [`TcpStream`]과 [`accept`].
//!
//! 소켓의 준비 상태는 방향(읽기, 쓰기)마다 따로, 이 모듈이 갖고 있다. 방향의 표시는 처음에 켜 두고
//! (우선 해 본다), 그 방향의 시스템 콜이 `WouldBlock`을 돌려줄 때 그 방향만 내리며, 그 방향의 준비
//! 이벤트가 올 때 다시 켠다. 표시가 내려간 방향은 시스템 콜을 하지 않고 기다리고, 이벤트는 그 방향을
//! 기다리던 태스크만 깨운다.
//!
//! 방향을 따로 다루는 이유는 Windows다. Windows에서는 소켓의 어느 연산이든 `WouldBlock`을 돌려주면
//! `mio`가 그 소켓에 등록된 방향을 모두 다시 켠다. 그래서 쓰기 이벤트에 읽어 보는 코드는 읽기의
//! `WouldBlock`이 쓰기 이벤트를 다시 부르고, 그 이벤트에 또 읽어 보면서 끝없이 돈다. 이벤트가 알려 준
//! 방향만 해 보면 이 고리가 생기지 않는다. Linux와 macOS에서도 같은 규칙으로 돌고, 손해는 없다.

use crate::budget;
use crate::executor::{self, Op};
use crate::task::park;
use corgio::mio;
use corgio::{Id, Ready};
use std::cell::{Cell, OnceCell, Ref, RefCell, RefMut};
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::io::{self, ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

/// 소켓이 실행기를 거쳐 스레드의 Poll에 등록된 정도.
#[derive(Clone, Copy)]
enum Registration {
    /// 아직 기다린 적이 없어 등록을 요청하지 않았다.
    Idle,
    /// 등록을 요청해 두었다. 지금 도는 콜백이 끝날 때 실행기가 등록한다.
    Requested,
    Done(Id),
    /// 등록하지 못했다. 이 소켓으로는 더 기다릴 수 없다. 이유는 `Io`의 `failure`에 적혀 있다.
    Failed,
}

/// 소켓의 한 방향.
struct Direction {
    /// 해 볼 만하다. 처음에는 켜져 있다.
    ready: Cell<bool>,
    /// 이 방향을 기다리는 태스크의 waker. 한 번에 하나다.
    waiter: Cell<Option<Waker>>,
}

impl Direction {
    fn new(ready: bool) -> Direction {
        Direction {
            ready: Cell::new(ready),
            waiter: Cell::new(None),
        }
    }

    // 준비 이벤트가 왔다. 표시를 켜고 기다리던 태스크를 깨운다.
    fn wake(&self) {
        self.ready.set(true);
        if let Some(waiter) = self.waiter.take() {
            waiter.wake();
        }
    }
}

/// 소켓을 쥔 것: 소켓 그대로이거나, 소켓을 품은 TLS 스트림(`tls` 모듈).
pub(crate) enum Transport {
    Tcp(mio::net::TcpStream),
    #[cfg(any(feature = "tls", feature = "tls-ring"))]
    Tls(Box<corgio_tls::TlsStream>),
    /// 소켓을 TLS 스트림으로 옮기는 동안 잠깐 비어 있다. 옮기는 함수(`Io::start_tls`) 밖에서는 보이지
    /// 않는다.
    #[cfg(any(feature = "tls", feature = "tls-ring"))]
    Moving,
}

impl Transport {
    fn socket(&self) -> &mio::net::TcpStream {
        match self {
            Transport::Tcp(socket) => socket,
            #[cfg(any(feature = "tls", feature = "tls-ring"))]
            Transport::Tls(tls) => tls.socket(),
            #[cfg(any(feature = "tls", feature = "tls-ring"))]
            Transport::Moving => unreachable!("the socket is only absent inside Io::start_tls"),
        }
    }

    fn socket_mut(&mut self) -> &mut mio::net::TcpStream {
        match self {
            Transport::Tcp(socket) => socket,
            #[cfg(any(feature = "tls", feature = "tls-ring"))]
            Transport::Tls(tls) => tls.socket_mut(),
            #[cfg(any(feature = "tls", feature = "tls-ring"))]
            Transport::Moving => unreachable!("the socket is only absent inside Io::start_tls"),
        }
    }
}

/// [`TcpStream`]과 실행기가 함께 쓰는 소켓 하나의 상태.
pub(crate) struct Io {
    socket: RefCell<Transport>,
    registration: Cell<Registration>,
    // 등록(또는 다시 등록)에 실패한 이유. 기다리는 쪽마다 같은 오류를 받도록 나눠 쓴다.
    failure: OnceCell<Arc<io::Error>>,
    read: Direction,
    write: Direction,
}

impl Io {
    /// 실행기가 등록하거나 등록을 해제할 때 쓰는 소켓.
    pub(crate) fn socket(&self) -> RefMut<'_, mio::net::TcpStream> {
        RefMut::map(self.socket.borrow_mut(), Transport::socket_mut)
    }

    // 읽고 쓰는 데 쓰는 소켓.
    fn tcp(&self) -> Ref<'_, mio::net::TcpStream> {
        Ref::map(self.socket.borrow(), Transport::socket)
    }

    /// 실행기가 소켓을 등록했다.
    pub(crate) fn registered(&self, id: Id) {
        self.registration.set(Registration::Done(id));
    }

    /// 실행기가 소켓을 등록하지 못했다. 기다리던 태스크를 깨워 그 오류를 받게 한다.
    pub(crate) fn failed(&self, error: io::Error) {
        // 처음 실패한 이유를 남긴다.
        let _ = self.failure.set(Arc::new(error));
        self.registration.set(Registration::Failed);
        for direction in [&self.read, &self.write] {
            if let Some(waiter) = direction.waiter.take() {
                waiter.wake();
            }
        }
    }

    // 등록에 실패한 이유를 담은 오류. 종류(`kind`)와 글이 원래 오류와 같다.
    fn failure(&self) -> io::Error {
        match self.failure.get() {
            Some(error) => io::Error::new(error.kind(), Arc::clone(error)),
            None => io::Error::other("socket registration failed"),
        }
    }

    /// 등록돼 있으면 그 번호.
    pub(crate) fn id(&self) -> Option<Id> {
        match self.registration.get() {
            Registration::Done(id) => Some(id),
            _ => None,
        }
    }

    /// 준비 이벤트가 왔다. 이벤트가 알려 준 방향만 켜고, 그 방향을 기다리던 태스크만 깨운다.
    pub(crate) fn ready(&self, ready: Ready) {
        #[cfg(any(feature = "tls", feature = "tls-ring"))]
        if let Transport::Tls(tls) = &mut *self.socket.borrow_mut() {
            // TLS 스트림에 알려 막힌 방향을 푼다(`corgio_tls::TlsStream`의 0번 규칙). 쓰기 이벤트에는
            // 세션에 남은 암호문을 여기서 내보낸다(4번 규칙). 읽는 태스크가 만든 답(경보)은
            // 쓰는 태스크가 없어도 이렇게 나가므로, 읽는 태스크는 쓰기 방향을 기다리지 않는다. 내보내다
            // 난 오류는 소켓에 남아 다음에 쓰는 호출이 알린다.
            tls.ready(ready);
            if ready.is_writable() {
                let _ = tls.flush();
            }
        }
        if ready.is_readable() {
            self.read.wake();
        }
        if ready.is_writable() {
            self.write.wake();
        }
    }

    // `direction`이 준비될 때까지 기다리게 한다: waker를 맡기고, 아직 등록하지 않은 소켓이면 등록을
    // 요청한다. 같은 방향을 기다리던 다른 태스크가 있었으면 그 waker는 버려진다.
    fn wait(self: &Rc<Self>, cx: &mut Context<'_>, direction: &Direction) -> io::Result<()> {
        if let Registration::Failed = self.registration.get() {
            return Err(self.failure());
        }
        self.request_registration();
        park(&direction.waiter, cx.waker());
        Ok(())
    }

    // 아직 등록을 요청하지 않은 소켓이면 지금 도는 태스크의 그룹에 등록하도록 요청한다. 요청했거나,
    // 등록됐거나, 등록에 실패한 소켓에는 아무 일도 하지 않는다.
    fn request_registration(self: &Rc<Self>) {
        if let Registration::Idle = self.registration.get() {
            self.registration.set(Registration::Requested);
            let shared = executor::current();
            shared.defer(Op::Register(Rc::clone(self), shared.current_group()));
        }
    }

    /// 등록을 요청했거나 등록을 마쳤다.
    #[cfg(all(test, any(feature = "tls", feature = "tls-ring")))]
    pub(crate) fn registration_requested(&self) -> bool {
        matches!(
            self.registration.get(),
            Registration::Requested | Registration::Done(_)
        )
    }

    // 쓰기 이벤트를 다시 기다리게 한다: 쓰기 표시를 내리고, 실행기에 이 소켓을 다시 등록하게 한다.
    //
    // 표시만 내려서는 모자란 OS가 있다. Windows에서 `mio`는 이벤트로 알린 방향을 꺼 두고
    // (`sys/windows/selector.rs`의 `feed_event`: `self.user_evts &= !afd_events`), 소켓 연산이
    // `WouldBlock`을 돌려줄 때만 다시 켠다(`sys/windows/mod.rs`의 `do_io`). 연결이 맺어졌는지 묻는
    // 호출(`take_error`, `peer_addr`)은 그 길을 타지 않으므로, 다시 등록해서(`do_io`가 하는 일과
    // 같다) 켠다. Linux와 macOS에서는 다시 등록하면 지금 준비돼 있는 방향이 이벤트로 다시 온다.
    fn rearm_write(self: &Rc<Self>) {
        self.write.ready.set(false);
        executor::current().defer(Op::Rearm(Rc::clone(self)));
    }

    // `direction`이 준비됐다는 표시가 켜질 때까지 기다린다. 시스템 콜은 하지 않는다.
    fn poll_ready(
        self: &Rc<Self>,
        cx: &mut Context<'_>,
        direction: &Direction,
    ) -> Poll<io::Result<()>> {
        if direction.ready.get() {
            return Poll::Ready(Ok(()));
        }
        match self.wait(cx, direction) {
            Ok(()) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }

    // `direction`의 연산 `op`를 한 번 해 본다. `op`는 소켓과, 이번에 옮겨도 되는 바이트 수의 상한
    // (`len`과 남은 예산 가운데 작은 쪽)을 받는다.
    fn poll_io(
        self: &Rc<Self>,
        cx: &mut Context<'_>,
        direction: &Direction,
        len: usize,
        mut op: impl FnMut(&mio::net::TcpStream, usize) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        loop {
            if !direction.ready.get() {
                return match self.wait(cx, direction) {
                    Ok(()) => Poll::Pending,
                    Err(error) => Poll::Ready(Err(error)),
                };
            }
            // 예산을 다 썼으면 다른 태스크에 차례를 넘긴다. 소켓은 아직 해 볼 만하고 새 이벤트는 오지
            // 않으므로 스스로 깨워 둔다.
            let budget = budget::remaining();
            if budget == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let result = op(&self.tcp(), len.min(budget));
            match result {
                Ok(n) => {
                    // 0바이트로 끝난 연산(상대가 보내기를 끝낸 뒤의 읽기, 빈 버퍼)도 하나로 센다.
                    // 그러지 않으면 그런 연산을 되풀이하는 태스크가 차례를 넘기지 않는다.
                    budget::charge(n.max(1));
                    return Poll::Ready(Ok(n));
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => direction.ready.set(false),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

/// TLS 층(`tls` 모듈)이 기다리는, 소켓의 한 방향.
#[cfg(any(feature = "tls", feature = "tls-ring"))]
#[derive(Clone, Copy)]
pub(crate) enum Side {
    Read,
    Write,
}

#[cfg(any(feature = "tls", feature = "tls-ring"))]
impl Io {
    /// 소켓을 TLS 스트림으로 옮긴다. `start`가 실패하면 소켓을 되돌려 두고 그 오류를 돌려준다. 소켓의
    /// 등록은 그대로 쓴다.
    ///
    /// 옮긴 소켓은 아직 등록하지 않았으면 등록을 요청한다. TLS 스트림은 태스크가 기다리지 않아도 쓰기
    /// 이벤트에 세션에 남은 암호문을 내보내야 하므로(`Io::ready`), 핸드셰이크가 한 번도 기다리지 않고
    /// 끝나더라도 이벤트를 받고 있어야 한다. 등록에 실패하면 다음에 기다리는 연산이 그 오류를 받는다.
    pub(crate) fn start_tls(
        self: &Rc<Self>,
        start: impl FnOnce(mio::net::TcpStream) -> Result<corgio_tls::TlsStream, corgio_tls::StartError>,
    ) -> io::Result<()> {
        let mut transport = self.socket.borrow_mut();
        let Transport::Tcp(socket) = std::mem::replace(&mut *transport, Transport::Moving) else {
            unreachable!("only a plain TcpStream starts TLS");
        };
        match start(socket) {
            Ok(tls) => {
                *transport = Transport::Tls(Box::new(tls));
                drop(transport);
                self.request_registration();
                Ok(())
            }
            Err(error) => {
                let (error, socket) = error.into_parts();
                *transport = Transport::Tcp(socket);
                Err(error)
            }
        }
    }

    /// TLS 스트림을 빌려 `f`를 부른다.
    pub(crate) fn with_tls<R>(&self, f: impl FnOnce(&mut corgio_tls::TlsStream) -> R) -> R {
        match &mut *self.socket.borrow_mut() {
            Transport::Tls(tls) => f(tls),
            _ => unreachable!("the socket has not started TLS"),
        }
    }

    /// `side`의 준비 이벤트를 기다리게 한다: 깨우개를 맡기고, 아직 등록하지 않은 소켓이면 등록을
    /// 요청한다. `Pending`이거나, 등록에 실패했으면 그 오류다.
    pub(crate) fn poll_wait<T>(
        self: &Rc<Self>,
        cx: &mut Context<'_>,
        side: Side,
    ) -> Poll<io::Result<T>> {
        let direction = match side {
            Side::Read => &self.read,
            Side::Write => &self.write,
        };
        match self.wait(cx, direction) {
            Ok(()) => Poll::Pending,
            Err(error) => Poll::Ready(Err(error)),
        }
    }
}

/// 태스크가 쓰는 TCP 연결. [`accept`]나 [`TcpStream::connect`]로 얻는다.
///
/// 연결은 그것을 처음 기다린 태스크의 스레드에 등록되고, 그 태스크의 그룹
/// ([`Group`](crate::Group))에 든다. 그 뒤로는 그 스레드를 떠나지 못한다(`Send`가 아니다).
///
/// 값을 버리면 소켓이 닫힌다. 아직 등록된 적이 없는 소켓(한 번도 기다린 적이 없는 연결)은 그
/// 자리에서 닫히고, 등록된 소켓은 지금 도는 태스크가 다음에 기다릴 때(실행기가 그 콜백을 마칠 때)
/// 등록이 해제되면서 닫힌다. 그래서 상대가 닫힘을 보는 때는 값을 버린 때보다 조금 늦을 수 있다.
///
/// # 한 방향에 태스크 하나
///
/// **같은 연결의 같은 방향(읽기, 또는 쓰기)은 한 번에 한 태스크만 기다려야 한다.** 한 방향을
/// 기다리는 waker는 하나만 두기 때문이다. 두 태스크가 같은 방향을 함께 기다리면 나중에 기다린 쪽이
/// 앞의 waker를 대체한다. 앞의 태스크는 그 방향의 이벤트로 깨워지지 않고, 다른 이유로 다시
/// poll될 때까지 멈춰 있다. 오류도 패닉도 나지 않으니, 이렇게 쓰지 않는 것은 사용자의 몫이다.
///
/// 읽기와 쓰기는 `&self`를 받으므로, 한 태스크가 읽는 동안 다른 태스크(또는 같은 태스크의 다른
/// future)가 같은 연결에 쓸 수 있다. 읽는 쪽 하나와 쓰는 쪽 하나는 서로를 막지 않는다.
///
/// # 차례 예산
///
/// 읽거나 쓴 바이트는 태스크의 예산([`corgio::Builder::turn_budget`], poll마다 다시 채워진다)에서
/// 깎인다. 0바이트로 끝난 연산과 [`accept`]는 1로 센다. 한 번의 연산은 남은 예산까지만 옮기고,
/// 예산이 0이면 연산은 다른 태스크가 돌 때까지 기다린다. 그래서 주고받을 것이 끊이지 않는 연결도 같은
/// 스레드의 다른 연결이 밀리지 않게 한다.
///
/// # 취소 안전성
///
/// 기다리던 future를 끝나기 전에 버렸을 때([`timeout`](crate::timeout) 등) 무슨 일이 생기는지다.
///
/// - [`read`](TcpStream::read), [`write`](TcpStream::write): 안전하다. 버려진 future는 바이트를
///   읽거나 쓰지 않았다.
/// - [`write_all`](TcpStream::write_all): 안전하지 않다. 앞부분만 쓰고 버려졌을 수 있고, 얼마나
///   썼는지 알 길이 없다.
/// - [`connect`](TcpStream::connect): 버리면 맺던 연결이 닫힌다.
pub struct TcpStream {
    io: Rc<Io>,
}

impl TcpStream {
    fn new(socket: mio::net::TcpStream, ready: bool) -> TcpStream {
        TcpStream {
            io: Rc::new(Io {
                socket: RefCell::new(Transport::Tcp(socket)),
                registration: Cell::new(Registration::Idle),
                failure: OnceCell::new(),
                read: Direction::new(ready),
                write: Direction::new(ready),
            }),
        }
    }

    /// `addr`에 연결한다. 연결이 맺어지면 끝난다. [`accept`]로 수락한 연결과 마찬가지로
    /// `TCP_NODELAY`를 켠다.
    ///
    /// 기다리는 시간에는 상한이 없다(OS가 포기할 때까지다). 상한을 두려면
    /// [`timeout`](crate::timeout)으로 감싼다.
    ///
    /// # Errors
    ///
    /// 소켓을 만들지 못했거나 연결이 거절되는 등 맺지 못했으면 그 오류를 돌려준다.
    ///
    /// # Panics
    ///
    /// 런타임의 태스크 밖에서 기다리면 패닉한다.
    pub async fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
        let socket = mio::net::TcpStream::connect(addr)?;
        // 연결이 맺어졌다는 사실은 쓰기 이벤트가 알려 준다. 그 전에는 읽지도 쓰지도 않는다.
        let stream = TcpStream::new(socket, false);
        let io = &stream.io;
        loop {
            poll_fn(|cx| io.poll_ready(cx, &io.write)).await?;
            // 이벤트가 왔으면 맺어졌거나 실패한 것이다(`mio::net::TcpStream::connect`의 문서).
            // 이유 없이 온 이벤트면 상대 주소가 아직 없으므로, 쓰기 이벤트를 다시 받게 해 두고 한 번
            // 더 기다린다.
            let connected = {
                let socket = io.tcp();
                match socket.take_error()? {
                    Some(error) => Err(error),
                    None => socket.peer_addr(),
                }
            };
            match connected {
                Ok(_) => break,
                Err(error) if error.kind() == ErrorKind::NotConnected => io.rearm_write(),
                Err(error) => return Err(error),
            }
        }
        // 수락한 연결과 같게 맞춘다. 맺어진 뒤에 켠다.
        io.tcp().set_nodelay(true)?;
        // 맺어진 뒤의 읽기는 수락한 연결과 마찬가지로 우선 해 본다.
        io.read.ready.set(true);
        Ok(stream)
    }

    /// 받은 바이트를 `buf`에 읽고 읽은 수를 돌려준다. 읽을 것이 올 때까지 기다린다. 0은 상대가
    /// 보내기를 끝냈다는 뜻이다(`buf`가 비어 있지 않을 때).
    ///
    /// 한 번에 남은 차례 예산까지만 읽는다.
    pub async fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        let io = &self.io;
        poll_fn(|cx| {
            io.poll_io(cx, &io.read, buf.len(), |mut socket, max| {
                socket.read(&mut buf[..max])
            })
        })
        .await
    }

    /// `buf`의 앞부분을 쓰고 쓴 수를 돌려준다. 한 바이트라도 쓸 수 있을 때까지 기다린다.
    ///
    /// 한 번에 남은 차례 예산까지만 쓴다.
    pub async fn write(&self, buf: &[u8]) -> io::Result<usize> {
        let io = &self.io;
        poll_fn(|cx| {
            io.poll_io(cx, &io.write, buf.len(), |mut socket, max| {
                socket.write(&buf[..max])
            })
        })
        .await
    }

    /// `buf`를 모두 쓴다.
    ///
    /// # Errors
    ///
    /// 쓰기가 실패하면 그 오류를 돌려준다. 그때까지 얼마나 썼는지는 알 수 없다. 소켓이 한 바이트도
    /// 받지 않으면 [`WriteZero`](ErrorKind::WriteZero)다.
    pub async fn write_all(&self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            match self.write(buf).await? {
                0 => return Err(ErrorKind::WriteZero.into()),
                n => buf = &buf[n..],
            }
        }
        Ok(())
    }

    /// 연결의 읽는 쪽, 쓰는 쪽, 또는 양쪽을 닫는다. 쓰는 쪽만 닫으면([`Shutdown::Write`]) 상대는
    /// 그때까지 보낸 것을 다 받은 뒤에 끝(0바이트)을 보고, 이쪽은 계속 읽을 수 있다.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.io.tcp().shutdown(how)
    }

    /// 상대의 주소.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.io.tcp().peer_addr()
    }

    /// 실행기와 함께 쓰는 소켓의 상태. TLS 층이 같은 등록 위에서 스트림을 돌리는 데 쓴다.
    #[cfg(any(feature = "tls", feature = "tls-ring"))]
    pub(crate) fn io(&self) -> &Rc<Io> {
        &self.io
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        // 등록한 적이 없으면 소켓을 닫기만 하면 되고, 이 값이 버려지면서 닫힌다. 등록했으면 등록을
        // 해제하는 일을 실행기에 맡기고, 소켓은 그 작업과 함께 닫힌다. 실행기가 이미 끝났으면 Poll도
        // 함께 닫혔다.
        if matches!(self.io.registration.get(), Registration::Idle) {
            return;
        }
        if let Some(shared) = executor::try_current() {
            shared.defer(Op::Deregister(Rc::clone(&self.io)));
        }
    }
}

#[cfg(test)]
impl TcpStream {
    /// 쓰기 이벤트를 다시 받게 해 두고(`Io::rearm_write`), 그 이벤트가 올 때까지 기다린다.
    pub(crate) async fn writable_after_rearm(&self) -> io::Result<()> {
        let io = &self.io;
        io.rearm_write();
        poll_fn(|cx| io.poll_ready(cx, &io.write)).await
    }

    /// 실행기가 이 소켓을 등록하지 못했을 때와 같은 상태로 만든다.
    pub(crate) fn fail_registration(&self, error: io::Error) {
        self.io.failed(error);
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TcpStream")
            .field("socket", &*self.io.tcp())
            .finish_non_exhaustive()
    }
}

/// 수락할 태스크를 기다리며 쌓아 둘 수 있는 연결 수의 상한(리슨 소켓 하나, 스레드 하나에 대해).
const ACCEPT_BACKLOG: usize = 1024;

/// 이 스레드에 맡겨졌지만 아직 태스크가 수락하지 않은, 리슨 소켓 하나의 연결들.
#[derive(Default)]
pub(crate) struct AcceptQueue {
    queue: VecDeque<io::Result<(mio::net::TcpStream, SocketAddr)>>,
    waiter: Option<Waker>,
}

impl AcceptQueue {
    /// 맡겨진 연결(또는 수락 오류)을 큐에 넣고, 기다리던 태스크의 waker를 내준다. 큐가 가득 찼으면
    /// 넣지 않고 버린다(연결이면 닫힌다).
    pub(crate) fn push(
        &mut self,
        accepted: io::Result<(mio::net::TcpStream, SocketAddr)>,
    ) -> Option<Waker> {
        if self.queue.len() < ACCEPT_BACKLOG {
            self.queue.push_back(accepted);
        }
        self.waiter.take()
    }

    /// 큐 맨 앞의 연결을 꺼낸다. 없으면 waker를 맡긴다. 기다리던 다른 태스크의 waker는 버려진다.
    pub(crate) fn poll_pop(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(mio::net::TcpStream, SocketAddr)>> {
        match self.queue.pop_front() {
            Some(accepted) => Poll::Ready(accepted),
            None => {
                self.waiter = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

/// `listener`번 리슨 소켓에서 이 스레드에 맡겨진 다음 연결을 수락한다. `listener`는
/// [`corgio::Builder::listen`]을 부른 순서(0부터)다.
///
/// 런타임이 수락한 연결은 수락한 순서대로 스레드에 돌아가며 맡겨지고([`corgio::Builder::listen`]), 이
/// 함수는 그 가운데 이 스레드의 몫만 수락한다. 그래서 연결을 수락하려면 스레드마다 수락하는 태스크를 둔다.
/// 연결은 논블로킹이고 `TCP_NODELAY`가 켜져 있다.
///
/// 수락하는 태스크가 없는 동안 맡겨진 연결은 리슨 소켓마다 1024개까지 쌓이고, 넘치는 연결은 닫힌다. 없는
/// 리슨 소켓 번호를 주면 끝나지 않는다.
///
/// 한 리슨 소켓에서 수락하는 태스크는 스레드마다 하나만 둔다. 둘이 함께 기다리면 나중 것만 깨워진다.
/// 기다리던 future를 버려도 연결을 잃지 않는다(취소에 안전하다). 연결 하나를 수락할 때마다 태스크의
/// 차례 예산에서 1을 깎는다. 그래서 쌓인 연결을 잇달아 수락하는 태스크도 예산만큼 수락하고 나면 다른 태스크에
/// 차례를 넘긴다.
///
/// # Errors
///
/// 런타임이 그 리슨 소켓에서 연결을 수락하지 못했으면([`corgio::Handler::accept_error`]) 그 오류를
/// 돌려준다. 런타임은 리슨을 그만두지 않으므로 다시 불러 계속 수락하면 된다.
///
/// # Panics
///
/// 런타임의 태스크 밖에서 기다리면 패닉한다.
pub async fn accept(listener: usize) -> io::Result<(TcpStream, SocketAddr)> {
    let accepted = poll_fn(|cx| {
        if budget::remaining() == 0 {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let accepted = executor::current().poll_accept(listener, cx);
        if accepted.is_ready() {
            budget::charge(1);
        }
        accepted
    });
    let (socket, peer) = accepted.await?;
    Ok((TcpStream::new(socket, true), peer))
}
