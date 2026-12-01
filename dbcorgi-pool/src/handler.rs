//! 쓰는 쪽이 구현하는 [`Handler`]와, 호출마다 빌려주는 [`Context`].

use crate::handle::Handle;
use crate::sources::{Id, Kind, Sources};
use mio::event::{Event, Source};
use mio::net::TcpStream;
use mio::{Interest, Registry};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};

/// 스레드 하나의 일을 맡는 쪽. 스레드마다 값이 하나씩 만들어지고, 모든 메서드는 그 스레드에서만 불린다.
///
/// 그래서 핸들러와 그 안의 연결 상태는 `Send`일 필요가 없고 잠금도 필요 없다. 대신 메서드가 돌아올
/// 때까지 그 스레드의 다른 연결은 모두 기다리므로, 메서드 안에서 막히는 호출(블로킹 I/O, 긴 계산,
/// 잠금 대기)을 하면 안 된다.
///
/// # 소스의 주인
///
/// 소켓 같은 소스는 핸들러가 갖는다. 런타임은 소스를 맡지 않고 번호([`Id`])만 내주며, 그 번호로 소식을
/// 전한다. 소스를 버리기 전에는 [`Context::deregister`]로 등록을 풀어야 한다.
///
/// # 에지 트리거
///
/// 준비 소식은 상태가 바뀔 때 한 번만 온다. [`ready`](Handler::ready)를 받은 핸들러는 읽기나 쓰기가
/// [`WouldBlock`](io::ErrorKind::WouldBlock)으로 끝날 때까지 계속하거나, 그 전에 물러난다면
/// [`Context::request_turn`]으로 다음 차례를 청해야 한다. 둘 다 하지 않고 돌아가면 소켓에 데이터가
/// 남아 있어도 다음 소식이 오지 않는다.
///
/// # 차례 예산
///
/// 한 연결이 스레드를 오래 붙들지 않도록, 한 번의 호출에서는 [`Context::turn_budget`] 바이트까지만
/// 처리하고 [`Context::request_turn`]으로 물러난다. 청한 차례는 같은 스레드의 다른 일이 돌 기회를 가진
/// 뒤에 [`turn`](Handler::turn)으로 꼭 한 번 돌아온다. 차례들 사이의 순서는 약속하지 않는다.
/// 예산을 지키는 일은 핸들러의 몫이다.
///
/// # 오류와 패닉
///
/// 메서드는 오류를 돌려주지 않는다. 연결에서 난 I/O 오류는 그 연결의 주인인 핸들러가 처리한다(대개
/// 등록을 풀고 닫는다). 핸들러가 패닉하면 그 스레드가 끝나고 런타임 전체가 멈추며,
/// [`Runtime::join`](crate::Runtime::join)이 그 패닉을 다시 일으킨다.
pub trait Handler {
    /// 다른 스레드나 런타임 밖에서 이 핸들러로 보내는 메시지. [`Handle::send`]로 보낸다.
    ///
    /// 소켓을 다른 스레드로 넘길 때도 이 길을 쓴다. 한 번 등록했던 `mio` 소켓은 그 Poll에 묶인 것으로
    /// 봐야 하므로, 등록을 풀고 [`std::net::TcpStream`]으로 바꿔 메시지에 싣고, 받은 스레드에서
    /// [`TcpStream::from_std`]로 다시 감싸 등록한다. `from_std`는 소켓의 모드를 바꾸지 않으므로,
    /// 런타임 밖에서 만든 소켓을 실어 보낼 때는 먼저 논블로킹으로 바꿔 둔다.
    type Message: Send + 'static;

    /// 듣기 소켓이 받은 연결이 이 스레드에 맡겨졌다.
    ///
    /// `listener`는 [`Builder::listen`](crate::Builder::listen)을 부른 순서(0부터)이고, `peer`는 상대 주소다.
    /// `stream`은 논블로킹이고 `TCP_NODELAY`가 켜져 있으며 아직 등록되지 않았다. 소식을 받으려면
    /// [`Context::register`]로 등록한다.
    ///
    /// 기본 구현은 연결을 버린다(닫는다).
    fn accepted(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        listener: usize,
        stream: TcpStream,
        peer: SocketAddr,
    ) {
        let _ = (cx, listener, stream, peer);
    }

    /// `listener`번 듣기 소켓에서 연결을 받다가 오류가 났다. 듣기 소켓을 가진 스레드에서 불린다.
    /// 받은 연결에 `TCP_NODELAY`를 켜지 못해 버린 경우에는 그 연결을 맡은 스레드에서 불린다.
    ///
    /// 런타임은 듣기를 그만두지 않는다. 다음 연결 소식이 오면 다시 받는다. 파일 디스크립터가 모자란
    /// 경우처럼 한동안 이어지는 오류에서는 대기열에 남은 연결이 다음 소식이 올 때까지 기다린다.
    ///
    /// 기본 구현은 아무 일도 하지 않는다.
    fn accept_error(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        listener: usize,
        error: io::Error,
    ) {
        let _ = (cx, listener, error);
    }

    /// 등록한 소스가 준비됐다. `ready`는 읽어 볼 차례인지, 써 볼 차례인지를 알려 준다.
    ///
    /// 에지 트리거이므로 [트레이트 설명](Handler#에지-트리거)의 의무를 지켜야 한다. 소식은 까닭 없이
    /// 올 수도 있으니, 해 본 읽기나 쓰기가 `WouldBlock`이면 오류로 보지 말고 다음 소식을 기다린다.
    fn ready(&mut self, cx: &mut Context<'_, Self::Message>, id: Id, ready: Ready);

    /// [`Context::request_turn`]으로 청한 차례가 돌아왔다.
    ///
    /// 기본 구현은 아무 일도 하지 않는다.
    fn turn(&mut self, cx: &mut Context<'_, Self::Message>, id: Id) {
        let _ = (cx, id);
    }

    /// [`Handle::send`]로 이 스레드에 보낸 메시지가 도착했다.
    ///
    /// 기본 구현은 메시지를 버린다.
    fn message(&mut self, cx: &mut Context<'_, Self::Message>, message: Self::Message) {
        let _ = (cx, message);
    }
}

/// 소스에 온 준비 소식.
///
/// 닫힘과 오류는 OS에 따라 어느 표시로 올지 정해져 있지 않다. 그래서 따로 알리지 않고, 읽는 쪽이
/// 닫힌 것은 읽기 소식에, 쓰는 쪽이 닫힌 것은 쓰기 소식에, 오류는 양쪽 소식에 넣는다. 핸들러는 읽거나
/// 써 보고 그 결과(0바이트, 오류)로 닫힘과 오류를 안다.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ready {
    readable: bool,
    writable: bool,
}

impl Ready {
    pub(crate) fn from_event(event: &Event) -> Ready {
        let failed = event.is_error();
        Ready {
            readable: event.is_readable() || event.is_read_closed() || failed,
            writable: event.is_writable() || event.is_write_closed() || failed,
        }
    }

    /// 읽어 볼 차례다: 읽을 데이터가 왔거나, 상대가 보내기를 끝냈거나, 오류가 났다.
    pub fn is_readable(self) -> bool {
        self.readable
    }

    /// 써 볼 차례다: 쓸 자리가 났거나(논블로킹 연결이 맺어진 것도 여기에 든다), 쓰는 쪽이 닫혔거나,
    /// 오류가 났다.
    pub fn is_writable(self) -> bool {
        self.writable
    }
}

/// 핸들러 호출마다 빌려주는 그 스레드의 창구: 소스 등록, 차례 청하기, 스레드 정보, 메시지 손잡이.
pub struct Context<'a, M> {
    pub(crate) registry: &'a Registry,
    pub(crate) sources: &'a mut Sources,
    pub(crate) handle: &'a Handle<M>,
    pub(crate) thread: usize,
    pub(crate) turn_budget: usize,
}

impl<M> Context<'_, M> {
    /// 소스를 이 스레드의 Poll에 등록하고 그 번호를 돌려준다. 이 뒤로 `interest`에 든 준비 소식이
    /// 그 번호와 함께 [`Handler::ready`]로 온다.
    ///
    /// 소스는 등록을 풀 때까지 살아 있어야 하고, 이 스레드를 떠나면 안 된다.
    ///
    /// 런타임은 등록된 소스의 파일 디스크립터를 적어 두고, 번호와 소스가 짝이 맞는지를 그것으로 본다.
    /// 그래서 소스는 [`AsRawFd`]여야 한다. 등록을 풀지 않고 소스를 닫으면 그 디스크립터가 등록된 채로
    /// 남아, OS가 같은 디스크립터 번호를 준 다음 소스의 등록이 `AlreadyExists`로 거절된다.
    ///
    /// # Errors
    ///
    /// 이 소스가 이 스레드에 이미 등록돼 있으면 [`AlreadyExists`](io::ErrorKind::AlreadyExists)를
    /// 돌려주고 앞의 등록은 건드리지 않는다. `mio`의 등록이 실패하면 그 오류를 돌려준다. 어느 쪽이든
    /// 번호는 만들어지지 않는다.
    pub fn register<S>(&mut self, source: &mut S, interest: Interest) -> io::Result<Id>
    where
        S: Source + AsRawFd + ?Sized,
    {
        let Some(id) = self.sources.insert(Kind::Source, source.as_raw_fd()) else {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "source is already registered on this thread",
            ));
        };
        if let Err(error) = self.registry.register(source, id.token(), interest) {
            self.sources.remove(id);
            return Err(error);
        }
        Ok(id)
    }

    /// 등록한 소스가 받을 준비 소식의 종류를 바꾼다. 번호는 그대로다. `interest`는 앞의 것을 대신한다.
    ///
    /// # Errors
    ///
    /// `id`가 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를 돌려주고 소스는 건드리지 않는다.
    /// `source`가 `id`로 등록한 소스가 아니면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고
    /// 아무것도 바꾸지 않는다. `mio`의 재등록이 실패하면 그 오류를 돌려준다.
    pub fn reregister<S>(&mut self, id: Id, source: &mut S, interest: Interest) -> io::Result<()>
    where
        S: Source + AsRawFd + ?Sized,
    {
        self.check(id, source.as_raw_fd())?;
        self.registry.reregister(source, id.token(), interest)
    }

    /// 소스의 등록을 푼다. 이 호출이 돌아오면 `id`는 죽은 번호이고, 그 번호의 소식과 차례는 이미
    /// 받아 둔 것이 있어도 핸들러에 오지 않는다. 소스를 버리기(닫기) 전에 불러야 한다.
    ///
    /// # Errors
    ///
    /// `id`가 이미 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를 돌려주고 소스는 건드리지 않는다.
    /// `source`가 `id`로 등록한 소스가 아니면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고
    /// 아무것도 바꾸지 않는다(번호는 살아 있다). `mio`의 등록 해제가 실패하면 그 오류를 돌려준다.
    /// 이때는 번호가 죽는다.
    pub fn deregister<S>(&mut self, id: Id, source: &mut S) -> io::Result<()>
    where
        S: Source + AsRawFd + ?Sized,
    {
        self.check(id, source.as_raw_fd())?;
        self.sources.remove(id);
        self.registry.deregister(source)
    }

    /// `id`의 다음 차례를 청한다. 이 호출이 돌아간 뒤, 이 스레드의 다른 일이 돌 기회를 가진 다음에
    /// [`Handler::turn`]이 그 번호로 꼭 한 번 불린다. 차례가 오기 전에 또 청해도 한 번만 불린다.
    /// 청한 차례들 사이의 순서는 약속하지 않는다.
    ///
    /// 차례 예산을 다 써서 물러날 때 쓴다. 죽은 번호면 아무 일도 하지 않는다.
    pub fn request_turn(&mut self, id: Id) {
        self.sources.request_turn(id);
    }

    /// 이 스레드의 번호. 0부터 [`threads`](Context::threads) - 1까지다.
    pub fn thread(&self) -> usize {
        self.thread
    }

    /// 런타임의 스레드 수.
    pub fn threads(&self) -> usize {
        self.handle.threads()
    }

    /// 한 번의 호출에서 한 연결이 처리할 바이트 수의 상한. [`Builder::turn_budget`](crate::Builder::turn_budget)으로
    /// 정한 값이다.
    pub fn turn_budget(&self) -> usize {
        self.turn_budget
    }

    /// 어느 스레드에든 메시지를 보낼 수 있는 손잡이. 복제해서 핸들러에 두거나 다른 스레드로 넘길 수 있다.
    pub fn handle(&self) -> &Handle<M> {
        self.handle
    }

    // 핸들러가 등록한 살아 있는 번호이고, 그 번호로 등록한 소스의 fd가 `fd`인지 본다.
    fn check(&self, id: Id, fd: RawFd) -> io::Result<()> {
        if self.sources.get(id) != Some(Kind::Source) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "source id is not registered",
            ));
        }
        if self.sources.fd(id) != Some(fd) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "source is not the one registered under this id",
            ));
        }
        Ok(())
    }
}

impl<M> fmt::Debug for Context<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("thread", &self.thread)
            .field("threads", &self.threads())
            .field("turn_budget", &self.turn_budget)
            .finish_non_exhaustive()
    }
}
