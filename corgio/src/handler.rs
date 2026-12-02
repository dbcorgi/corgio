//! 사용자가 구현하는 [`Handler`]와, 호출마다 빌려주는 [`Context`].

use crate::handle::Handle;
use crate::interest::Interest;
use crate::net::TcpStream;
use crate::raw::sealed::Token;
use crate::raw::{RawSource, Source};
use crate::shares::Group;
use crate::sources::{Id, Kind, Ready, Sources};
use crate::timers::{Owner, TimerId, Timers};
use mio::Registry;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// 스레드 하나의 일을 맡는 쪽. 스레드마다 값이 하나씩 만들어지고, 모든 메서드는 그 스레드에서만 불린다.
///
/// 그래서 핸들러와 그 안의 연결 상태는 `Send`일 필요가 없고 잠금도 필요 없다. 대신 메서드가 돌아올
/// 때까지 그 스레드의 다른 연결은 모두 기다리므로, 메서드 안에서 막히는 호출(블로킹 I/O, 긴 계산,
/// 잠금 대기)을 하면 안 된다.
///
/// # 소스의 주인
///
/// 소켓 같은 소스는 핸들러가 갖는다. 런타임은 소스를 맡지 않고 번호([`Id`])만 내주며, 그 번호로 이벤트를
/// 전한다. 소스를 버리기 전에는 [`Context::deregister`]로 등록을 해제해야 한다.
///
/// # 에지 트리거
///
/// 준비 이벤트는 상태가 바뀔 때 온다(Windows에서는 같은 상태로 다시 올 수도 있다. [`ready`](Handler::ready)의
/// 설명을 본다). [`ready`](Handler::ready)를 받은 핸들러는 읽기나 쓰기가
/// [`WouldBlock`](io::ErrorKind::WouldBlock)으로 끝날 때까지 계속하거나, 그 전에 물러난다면
/// [`Context::request_turn`]으로 다음 차례를 요청해야 한다. 둘 다 하지 않고 돌아가면 소켓에 데이터가
/// 남아 있어도 다음 이벤트가 오지 않는다.
///
/// `WouldBlock`을 받은 방향은 그 방향의 이벤트가 올 때까지 다시 해 보지 않는다. Windows에서는 이것을
/// 지키지 않으면 스레드가 헛돈다. 이유와 OS별 차이는 [`ready`](Handler::ready)의 "막힌 쪽은 다시 해
/// 보지 않는다"에 적혀 있다.
///
/// # 차례 예산
///
/// 한 연결이 스레드를 오래 붙들지 않도록, 한 번의 호출에서는 [`Context::turn_budget`] 바이트까지만
/// 처리하고 [`Context::request_turn`]으로 물러난다. 요청된 차례는 그 호출이 돌아간 뒤에
/// [`turn`](Handler::turn)으로 꼭 한 번 돌아온다. 같은 그룹에서 먼저 큐에 들어간 소스의 일이 그보다 먼저
/// 돌고, 다른 그룹의 일과는 몫에 따라 번갈아 돈다. 예산을 지키는 일은 핸들러의 몫이다.
///
/// # 그룹과 몫
///
/// 소스는 그룹([`Group`])에 넣을 수 있다([`Context::register_in`]). 그룹을 만든 스레드에서는 준비
/// 이벤트와 요청된 차례가 곧바로 전해지지 않고 그 소스의 그룹 큐에 들어갔다가 전해지며, 여러 그룹의 큐에 일이
/// 들어 있으면 스레드가 [`ready`](Handler::ready)와 [`turn`](Handler::turn)에 쓰는 시간이 그룹의 몫에
/// 비례해 나뉜다. 몫에 대해 무엇을 약속하는지는 [`Group`]에 적혀 있다.
///
/// 그룹을 만든 스레드는 큐에 들어간 일을 한 번에 0.5밀리초까지만, 그리고 시작할 때 큐에 들어 있던 수만큼만 돌린
/// 뒤 Poll로 돌아가 새 이벤트를 큐에 넣고 기한이 된 타이머, 메시지, 멈춤 표시를 살핀다. 시간은 일 하나가
/// 끝날 때마다 재므로, 돌고 있던 일 하나(같은 소스의 `turn`과 `ready`가 붙어 있으면 두 호출)는
/// 0.5밀리초를 넘겨서도 끝까지 돈다. 첫 그룹을 만든 호출이 돌아간 뒤에 도는 일부터 이렇게 한다.
///
/// 그룹을 만들지 않은 스레드(그룹이 기본 그룹 하나뿐인 스레드)에서는 나눌 것이 없다. 준비 이벤트는
/// Poll에서 받은 자리에서 전해지고, 요청된 차례는 한 주기에 한 번씩 큐에 들어간 순서대로 돈다. 시간은 재지
/// 않는다.
///
/// # 전달에 대한 약속
///
/// 위의 두 가지 스레드는 이벤트와 차례를 다르게 전한다. 스레드는 그룹을 만들면 앞의 방식으로, 만든 그룹을
/// 모두 없애면 뒤의 방식으로 바뀐다. 어느 쪽에서든, 그리고 바뀌는 도중에도 지켜지는 약속은 셋이다.
///
/// - 살아 있는 등록에 온 준비 이벤트는 그 번호의 [`ready`](Handler::ready)로 전해진다. 따로 전해지거나,
///   같은 번호에 나중에 전해지는 이벤트에 합쳐진다. 등록을 해제한 번호로는 전해지지 않고, 그 번호에 와 있던
///   이벤트는 버려진다.
/// - 요청된 차례는 그 등록이 살아 있는 동안 [`turn`](Handler::turn)으로 꼭 한 번 전해진다.
/// - 기한이 된 타이머, 메시지, 멈춤([`Handle::stop`])은 이벤트와 차례가 아무리 쌓여 있어도 밀리지 않는다.
///
/// 런타임이 멈추면 아직 전하지 않은 것은 버려진다([`Handle::stop`]).
///
/// 그 밖의 것은 약속이 아니다. 두 가지 스레드에서 서로 다르고 앞으로 바뀔 수 있으니, 여기에 기대는
/// 핸들러를 쓰면 안 된다.
///
/// - 준비 이벤트가 Poll에서 받은 그 주기에 전해지는지. 그룹을 만든 스레드에서는 그룹의 몫과 큐 순서에
///   따라 뒤의 주기로 밀릴 수 있다.
/// - 한 소스의 읽기 이벤트와 쓰기 이벤트가 한 번에 오는지 따로 오는지. 그룹을 만든 스레드에서는 큐에 들어 있는
///   동안 온 이벤트가 하나로 합쳐진다.
/// - 같은 번호의 `turn`과 `ready`가 잇달아 불리는지. 그룹을 만든 스레드에서는 차례가 큐에 들어 있는 동안
///   이벤트가 오면 런타임이 `turn`을 부르고 곧바로 `ready`를 부른다. 그룹을 만들지 않은 스레드에서는 둘이
///   따로, 대개 `ready`가 먼저 불린다.
/// - 요청된 차례가 오기 전에 스레드가 Poll을 거치는지([`Context::request_turn`]).
///
/// # 오류와 패닉
///
/// 메서드는 오류를 돌려주지 않는다. 연결에서 난 I/O 오류는 그 연결의 주인인 핸들러가 처리한다(대개
/// 등록을 해제하고 닫는다). 핸들러가 패닉하면 그 스레드가 끝나고 런타임 전체가 멈추며,
/// [`Runtime::join`](crate::Runtime::join)이 그 패닉을 다시 일으킨다.
pub trait Handler {
    /// 다른 스레드나 런타임 밖에서 이 핸들러로 보내는 메시지. [`Handle::send`]로 보낸다.
    ///
    /// 소켓을 다른 스레드로 넘길 때도 이 길을 쓴다. 한 번 등록했던 소켓은 그 Poll에 묶인 것으로
    /// 봐야 하므로, 등록을 해제하고 [`std::net::TcpStream`]으로 바꿔 메시지에 싣고, 받은 스레드에서
    /// [`TcpStream::from_std`]로 다시 감싸 등록한다. `from_std`는 소켓의 모드를 바꾸지 않으므로,
    /// 런타임 밖에서 만든 소켓을 실어 보낼 때는 먼저 논블로킹으로 바꿔 둔다.
    type Message: Send + 'static;

    /// 리슨 소켓이 수락한 연결이 이 스레드에 맡겨졌다.
    ///
    /// `listener`는 [`Builder::listen`](crate::Builder::listen)을 부른 순서(0부터)이고, `peer`는 상대 주소다.
    /// `stream`은 논블로킹이고 `TCP_NODELAY`가 켜져 있으며 아직 등록되지 않았다. 이벤트를 받으려면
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

    /// `listener`번 리슨 소켓에서 연결을 수락하지 못했다. 두 경우에 불린다.
    ///
    /// - 리슨 소켓에서 수락이 실패했다. 리슨 소켓을 가진 스레드에서 불린다. 런타임은 리슨을 그만두지
    ///   않고, 그 리슨 소켓에서 수락을 잠깐(0.5초) 쉬었다가 다시 수락한다. 대기열에 남은 연결은 새 연결이
    ///   더 오지 않아도 그때 수락된다. 파일 디스크립터가 모자란 경우처럼 오류가 이어지는 동안에는 다시
    ///   수락해 볼 때마다, 곧 0.5초에 한 번씩 불린다. 수락에 실패한 그 연결이 어떻게 되는지는 OS에 달렸다.
    ///   파일 디스크립터가 모자랄 때 Linux는 연결을 대기열에 그대로 두지만, macOS는 그 연결을 버린다.
    ///   Windows에서 어떻게 되는지는 확인하지 못했다.
    /// - 수락한 연결에 `TCP_NODELAY`를 켜지 못했다. 그 연결을 맡은 스레드에서 불리고, 그 연결만 버려진다.
    ///   수락을 쉬지는 않는다.
    ///
    /// 수락하려던 연결 하나에 그치는 수락 오류(수락하기 전에 상대가 끊은 연결 등)에는 불리지 않는다. 런타임은
    /// 그 연결을 건너뛰고 쉬지 않고 다음 연결을 수락한다.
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
    /// 에지 트리거이므로 [트레이트 설명](Handler#에지-트리거)의 의무를 지켜야 한다. 이벤트는 이유 없이
    /// 올 수도 있으니, 해 본 읽기나 쓰기가 `WouldBlock`이면 오류로 보지 말고 다음 이벤트를 기다린다.
    ///
    /// # 막힌 쪽은 다시 해 보지 않는다
    ///
    /// 읽기가 `WouldBlock`을 돌려줬으면 [`Ready::is_readable`]인 이벤트가 올 때까지 다시 읽지 않고, 쓰기가
    /// `WouldBlock`을 돌려줬으면 [`Ready::is_writable`]인 이벤트가 올 때까지 다시 쓰지 않는다. 이벤트가
    /// 알려 주지 않은 방향을 "혹시나" 해 보지 않는다는 뜻이다. 소켓마다 방향별로 "해 볼 만한가"를 적어
    /// 두면 된다: `WouldBlock`을 받으면 내리고, 그 방향의 이벤트가 오면 올린다(`examples/redis_relay.rs`).
    /// 읽기만 등록해 둔 소켓에는 쓰기 이벤트가 오지 않으므로, 그런 소켓의 이벤트에는 언제나 읽어 봐도 된다.
    ///
    /// OS마다 이것을 어겼을 때 생기는 일이 다르다.
    ///
    /// - Linux(epoll)와 macOS(kqueue): 이벤트는 상태가 바뀔 때만 온다. 막힌 쪽을 다시 해 보면 헛된 시스템 콜
    ///   하나로 끝난다.
    /// - Windows(IOCP): `mio`가 에지 트리거를 흉내 낸다. 이벤트를 한 번 전한 방향은 꺼 두었다가
    ///   (`mio` 1.2.5 `src/sys/windows/selector.rs`의 `SockState::feed_event`), 그 소켓의 읽기나 쓰기가
    ///   `WouldBlock`을 돌려주면 그 소켓에 등록된 방향을 **모두** 다시 켠다
    ///   (`src/sys/windows/mod.rs`의 `IoSourceState::do_io`). 다시 켠 방향이 그때 준비돼 있으면 이벤트가
    ///   곧바로 또 온다. 그래서 읽기와 쓰기를 함께 등록한 소켓에서 읽기가 `WouldBlock`으로 끝나면, 소켓에
    ///   쓸 자리가 있는 한 쓰기 이벤트가 한 번 더 온다. 그 이벤트에 또 읽어 `WouldBlock`을 받으면 쓰기 이벤트가
    ///   또 오고, 이것이 끝없이 되풀이된다(한가한 연결 하나에 0.5초 동안 수만 번). 같은 식으로, 쓰기가
    ///   막힌 소켓에 읽지 않은 데이터가 남아 있으면 쓰기를 다시 해 볼 때마다 읽기 이벤트가 다시 온다.
    ///   규칙을 지키는 핸들러에게는 `WouldBlock`마다 이벤트가 한 번 더 올 뿐이고, 그 이벤트에는 할 일이 없다.
    ///
    /// # 차례에 이어서 올 때
    ///
    /// 그룹을 만든 스레드에서, 이 소스에 요청된 차례가 큐에 들어 있는 동안 이벤트가 왔으면 런타임은 그 소스의
    /// [`turn`](Handler::turn)을 부르고 곧바로 이어서 이 메서드를 부른다. 두 메서드가 똑같이 차례
    /// 예산만큼 읽고 쓰는 핸들러라면 그 소스는 이때 예산의 두 배까지 일한다. 그러지 않으려면 바로 앞의
    /// 호출이 같은 번호의 `turn`이었을 때는 여기서 읽고 쓰지 말고 [`Context::request_turn`]으로 미룬다.
    /// 미룬 일은 다음 차례에 하므로 이벤트를 잃지 않는다. `examples/redis_relay.rs`가 그렇게 한다.
    ///
    /// 둘이 붙어 오는지는 약속이 아니다([트레이트 설명](Handler#전달에-대한-약속)). 그룹을 만들지 않은
    /// 스레드에서는 붙어 오지 않으므로, 그런 스레드만 쓰는 핸들러는 이 일을 하지 않아도 된다.
    fn ready(&mut self, cx: &mut Context<'_, Self::Message>, id: Id, ready: Ready);

    /// [`Context::request_turn`]으로 요청한 차례가 돌아왔다.
    ///
    /// 그룹을 만든 스레드에서는 이 호출에 곧바로 이어서 같은 번호의 [`ready`](Handler::ready)가 불릴 수
    /// 있다(그 메서드의 "차례에 이어서 올 때").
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

    /// [`Context::set_timer`]로 건 타이머가 울렸다. 타이머마다 많아야 한 번 불리고, 기한 전에는 불리지
    /// 않는다. `data`는 그 타이머를 걸 때 준 값이다.
    ///
    /// 불릴 때 `timer`는 이미 죽은 번호다. 다시 울리게 하려면 새로 건다.
    ///
    /// 지금 런타임은 이벤트 루프 한 주기에서 기한이 된 타이머, 준비 이벤트, 메시지, 요청된 차례의 순서로
    /// 일한다. 그룹을 만든 스레드에서는 준비 이벤트가 요청된 차례와 함께 맨 뒤에 돈다. 이 순서는 약속이
    /// 아니다. 약속하는 것은 기한이 된 타이머가 다른 일에 밀리지 않는다는 것뿐이다.
    ///
    /// 기본 구현은 아무 일도 하지 않는다.
    fn timer(&mut self, cx: &mut Context<'_, Self::Message>, timer: TimerId, data: usize) {
        let _ = (cx, timer, data);
    }
}

/// 핸들러 호출마다 빌려주는 그 스레드의 창구: 소스 등록, 그룹과 몫, 차례 요청, 타이머, 스레드 정보,
/// 메시지 손잡이.
pub struct Context<'a, M> {
    pub(crate) registry: &'a Registry,
    pub(crate) sources: &'a mut Sources,
    pub(crate) timers: &'a mut Timers,
    pub(crate) handle: &'a Handle<M>,
    pub(crate) thread: usize,
    pub(crate) cpu: Option<usize>,
    pub(crate) turn_budget: usize,
    // 이 스레드에 등록된 소켓 수를 세는가(Balance::FewestSources).
    pub(crate) count_sources: bool,
}

impl<M> Context<'_, M> {
    /// 소스를 이 스레드의 Poll에 등록해 기본 그룹([`Group::default`])에 넣고 그 번호를 돌려준다.
    /// 이 뒤로 `interest`에 든 준비 이벤트가 그 번호와 함께 [`Handler::ready`]로 온다.
    ///
    /// 소스는 등록을 해제할 때까지 살아 있어야 하고, 이 스레드를 떠나면 안 된다. 다른 스레드로 넘길 때는
    /// 등록을 해제한 뒤 넘기고, 받은 스레드에서 다시 등록한다([`Handler::Message`]). 유닉스에서는 이것을
    /// 어기고 다른 스레드에 또 등록해도 디버그 빌드에서 잡히지 않는다. 런타임의 검사는 스레드마다 따로라
    /// 다른 스레드의 등록을 보지 못하고, 파일 디스크립터를 그대로 등록하므로 `mio` 소켓이 디버그 빌드에서
    /// 하던 검사(다른 Poll에 다시 등록하면 오류)도 없다.
    ///
    /// 등록할 수 있는 것은 [`Source`]에 적혀 있다. 유닉스에서는 파일 디스크립터가 있는 것이면 되고,
    /// Windows에서는 [`net`](crate::net)의 소켓뿐이다. 런타임은 OS가 등록된 소스에 준 번호(유닉스의 파일
    /// 디스크립터, Windows의 소켓 핸들)를 적어 두고, 번호와 소스가 짝이 맞는지를 그것으로 본다. 등록을
    /// 해제하지 않고 소스를 닫으면 그 번호가 등록된 채로 남아, OS가 같은 번호를 준 다음 소스의 등록이
    /// `AlreadyExists`로 거절된다.
    ///
    /// # Errors
    ///
    /// 이 소스가 이 스레드에 이미 등록돼 있으면 [`AlreadyExists`](io::ErrorKind::AlreadyExists)를
    /// 돌려주고 앞의 등록은 건드리지 않는다. Poll의 등록이 실패하면 그 오류를 돌려준다. 어느 쪽이든
    /// 번호는 만들어지지 않는다.
    pub fn register<S>(&mut self, source: &mut S, interest: Interest) -> io::Result<Id>
    where
        S: Source + ?Sized,
    {
        self.register_in(Group::default(), source, interest)
    }

    /// 소스를 이 스레드의 Poll에 등록해 `group`에 넣는다. 그 밖에는 [`register`](Context::register)와
    /// 같다. 이 소스의 준비 이벤트와 요청된 차례는 그 그룹의 몫 안에서 전해진다. 소스의 그룹은 등록을 해제할
    /// 때까지 바뀌지 않는다.
    ///
    /// # Errors
    ///
    /// [`register`](Context::register)의 오류에 더해, `group`이 죽은 번호면
    /// [`NotFound`](io::ErrorKind::NotFound)를 돌려준다. 이때도 번호는 만들어지지 않는다.
    pub fn register_in<S>(
        &mut self,
        group: Group,
        source: &mut S,
        interest: Interest,
    ) -> io::Result<Id>
    where
        S: Source + ?Sized,
    {
        let id = self
            .sources
            .insert(Kind::Source, source.raw_source(Token), group)?;
        if let Err(error) = source.register(self.registry, id.token(), interest.to_mio(), Token) {
            self.sources.remove(id);
            return Err(error);
        }
        if self.count_sources {
            self.handle.add_source(self.thread);
        }
        Ok(id)
    }

    /// 몫이 `share`인 그룹을 이 스레드에 만든다. 몫은 1부터 [`MAX_SHARE`](crate::MAX_SHARE)(10000)까지의
    /// 정수이고, 다른 그룹의 몫과 견준 비율만 뜻이 있다. 기본 그룹의 처음 몫은
    /// [`DEFAULT_SHARE`](crate::DEFAULT_SHARE)(100)다. 무엇을 어떻게 나누는지는 [`Group`]에 적혀 있다.
    ///
    /// 그룹이 기본 그룹 말고도 있는 동안, 스레드는 준비 이벤트를 큐에 넣고 큐에서 일을 하나 꺼내 전할
    /// 때마다 시계를 한 번 읽는다. 이 호출이 돌아간 뒤에 도는 일부터 그렇게 한다. 그 스레드의 모든
    /// 소스가, 기본 그룹에 남은 소스도 이때부터 달리 전해진다
    /// ([`Handler`](Handler#전달에-대한-약속)). 다음에 일할 그룹을 고르는 데 드는 일은 큐에 일이 들어 있는
    /// 그룹 수의 로그에 비례한다.
    ///
    /// # Errors
    ///
    /// 몫이 범위 밖이면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고 그룹을 만들지 않는다.
    pub fn create_group(&mut self, share: u32) -> io::Result<Group> {
        self.sources.shares.create(share)
    }

    /// 그룹의 몫을 바꾼다. 시간은 일이 끝날 때 그때의 몫으로 셈하므로, 지금 돌고 있는 일(이 호출을 한
    /// 핸들러 호출)이 그 그룹의 것이면 그 일부터 새 몫으로 셈한다. 이미 셈한 시간은 다시 셈하지 않는다.
    /// 기본 그룹의 몫도 바꿀 수 있다.
    ///
    /// # Errors
    ///
    /// `group`이 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를, 몫이 범위
    /// (1~[`MAX_SHARE`](crate::MAX_SHARE)) 밖이면 [`InvalidInput`](io::ErrorKind::InvalidInput)을
    /// 돌려주고 아무것도 바꾸지 않는다.
    pub fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        self.sources.shares.set_share(group, share)
    }

    /// 그룹을 없앤다. 이 호출이 돌아오면 `group`은 죽은 번호다. 그 그룹에 등록한 소스의 등록을 모두 해제한
    /// 뒤에 불러야 한다.
    ///
    /// # Errors
    ///
    /// `group`이 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를, 기본 그룹이면
    /// [`InvalidInput`](io::ErrorKind::InvalidInput)을, 그 그룹에 등록된 소스나
    /// [`create_token`](Context::create_token)으로 만든 자리가 남아 있으면
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy)를 돌려주고 아무것도 바꾸지 않는다.
    pub fn remove_group(&mut self, group: Group) -> io::Result<()> {
        self.sources.shares.remove(group)
    }

    /// 등록한 소스가 받을 준비 이벤트의 종류를 바꾼다. 번호는 그대로다. `interest`는 앞의 것을 대신한다.
    ///
    /// # Errors
    ///
    /// `id`가 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를 돌려주고 소스는 건드리지 않는다.
    /// `source`가 `id`로 등록한 소스가 아니면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고
    /// 아무것도 바꾸지 않는다. Poll의 재등록이 실패하면 그 오류를 돌려준다.
    pub fn reregister<S>(&mut self, id: Id, source: &mut S, interest: Interest) -> io::Result<()>
    where
        S: Source + ?Sized,
    {
        self.check(id, source.raw_source(Token))?;
        source.reregister(self.registry, id.token(), interest.to_mio(), Token)
    }

    /// 소스의 등록을 해제한다. 이 호출이 돌아오면 `id`는 죽은 번호이고, 그 번호의 이벤트와 차례는 이미
    /// 받아 둔 것이 있어도 핸들러에 오지 않는다. 소스를 버리기(닫기) 전에 불러야 한다.
    ///
    /// # Errors
    ///
    /// `id`가 이미 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를 돌려주고 소스는 건드리지 않는다.
    /// `source`가 `id`로 등록한 소스가 아니면 [`InvalidInput`](io::ErrorKind::InvalidInput)을 돌려주고
    /// 아무것도 바꾸지 않는다(번호는 살아 있다). Poll의 등록 해제가 실패하면 그 오류를 돌려준다.
    /// 이때는 번호가 죽는다.
    pub fn deregister<S>(&mut self, id: Id, source: &mut S) -> io::Result<()>
    where
        S: Source + ?Sized,
    {
        self.check(id, source.raw_source(Token))?;
        self.sources.remove(id);
        // Poll의 해제가 실패해도 번호는 죽으므로, 셈에서는 여기서 뺀다.
        if self.count_sources {
            self.handle.remove_source(self.thread);
        }
        source.deregister(self.registry, Token)
    }

    /// 소스 없이 차례만 받는 자리를 `group`에 만들고 그 번호를 돌려준다. 기본 그룹에 두려면
    /// [`Group::default`]를 준다.
    ///
    /// 이 번호는 Poll에 등록되지 않으므로 준비 이벤트를 받지 않는다. 받는 것은
    /// [`request_turn`](Context::request_turn)으로 요청한 차례뿐이고, 그 차례는 소스의 차례와 똑같이
    /// `group`의 큐에 들어갔다가 [`Handler::turn`]으로 전해진다. 그룹을 만든 스레드에서는 그 호출에 걸린
    /// 시간이 `group`에 매겨진다([`Group`]). 소켓에 묶이지 않은 일(자기 실행 큐를 가진 층이 태스크를
    /// 돌리는 일 등)을 그룹의 몫 안에서 돌릴 때 쓴다.
    ///
    /// 파일 디스크립터나 소켓 핸들 같은 OS 자원을 쓰지 않는다. 자리 번호([`Id::slot`])는 소스의
    /// 번호와 같은 표에서 나오므로, 살아 있는 번호끼리는 소스든 이 자리든 자리 번호가 겹치지 않는다.
    /// 이 자리가 남아 있는 그룹은 소스가 남아 있는 그룹과 마찬가지로 없앨 수 없다
    /// ([`remove_group`](Context::remove_group)).
    ///
    /// # Errors
    ///
    /// `group`이 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)를 돌려주고 번호를 만들지 않는다.
    pub fn create_token(&mut self, group: Group) -> io::Result<Id> {
        self.sources.insert_token(group)
    }

    /// [`create_token`](Context::create_token)으로 만든 자리를 없앤다. 이 호출이 돌아오면 `id`는 죽은
    /// 번호이고, 요청해 둔 차례가 있어도 전해지지 않는다.
    ///
    /// # Errors
    ///
    /// `id`가 죽은 번호이거나 소스를 등록해 받은 번호면 [`NotFound`](io::ErrorKind::NotFound)를
    /// 돌려주고 아무것도 바꾸지 않는다.
    pub fn remove_token(&mut self, id: Id) -> io::Result<()> {
        if self.sources.get(id) != Some(Kind::Token) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "token id is not live",
            ));
        }
        self.sources.remove(id);
        Ok(())
    }

    /// `id`의 다음 차례를 요청한다. 지금 도는 핸들러 호출이 돌아간 뒤에 [`Handler::turn`]이 그 번호로
    /// 꼭 한 번 불린다. 차례가 오기 전에 또 요청해도 한 번만 불린다. 그 전에 등록을 해제하면 불리지 않는다.
    ///
    /// 차례는 그 소스의 그룹 큐에 들어간다. 같은 그룹에서 먼저 큐에 들어간 소스들의 일이 먼저 돈다. 다른 그룹의
    /// 일과 어느 쪽이 먼저인지는 몫이 정한다([`Group`]). 그래서 그룹 큐에 들어간 소스가 이것뿐이면 다른
    /// 그룹의 일을 사이에 두지 않고 잇달아 올 수도 있다.
    ///
    /// 차례가 오기 전에 스레드가 Poll을 거치는지는 약속하지 않는다. 지금은 이렇다. 그룹을 만들지 않은
    /// 스레드에서 [`Handler::turn`] 안에서 요청한 차례는 Poll을 한 번 거친 뒤에 온다. 그 밖의 호출 안에서
    /// 요청한 차례는 같은 주기의 끝에 올 수 있다. 그룹을 만든 스레드에서는 어디서 요청했든 같은 주기에 올 수
    /// 있다. 어느 때든 스레드의 나머지 일(타이머, 메시지, 새 준비 이벤트를 받는 일)은 밀리지 않는다
    /// ([트레이트 설명](Handler#그룹과-몫)).
    ///
    /// 그룹을 만든 스레드에서, 차례가 큐에 들어 있는 동안 같은 소스에 준비 이벤트가 오면 둘은 한 번에
    /// 전해진다. 런타임이 `turn`을 부르고 곧바로 `ready`를 부른다([`Handler::ready`]).
    ///
    /// 차례 예산을 다 써서 물러날 때 쓴다. 죽은 번호면 아무 일도 하지 않는다.
    /// [`create_token`](Context::create_token)으로 만든 번호에도 똑같이 쓴다.
    pub fn request_turn(&mut self, id: Id) {
        self.sources.request_turn(id);
    }

    /// `deadline`에 한 번 울릴 타이머를 이 스레드에 건다. 울리면 [`Handler::timer`]가 돌려받은 번호와
    /// `data`로 불린다. 타이머는 건 스레드에서만 울리고, 다른 스레드의 타이머를 만지는 길은 없다.
    ///
    /// `data`는 런타임이 뜻을 모르고 그대로 돌려주는 값이다(`mio`의 `Token`과 같은 구실이다). 타이머가
    /// 무엇의 것인지(연결 표의 자리 번호 등)를 실어 두면, 핸들러가 번호에서 상태를 찾는 표를 따로 둘
    /// 필요가 없다. 옮겨도([`reset_timer`](Context::reset_timer)) 값은 그대로다.
    ///
    /// # 보장
    ///
    /// - 많아야 한 번 울린다. 울리거나 취소되면 번호는 죽는다.
    /// - 기한 전에는 울리지 않는다. 얼마나 늦게 울리는지는 약속하지 않는다. 다만 스레드는 이벤트 루프의
    ///   한 주기를 돌 때마다 기한이 된 타이머를 살피므로, 이벤트나 요청된 차례로 바쁜 스레드에서도 타이머가
    ///   밀리지 않는다. 늦어지는 폭은 그 스레드가 한 주기에 하는 일만큼이다. 그룹을 만든 스레드에서는
    ///   한 주기가 기한이 된 다른 타이머, 메시지 한 묶음(256개까지), 큐에 들어간 일 0.5밀리초어치(돌고 있던
    ///   일 하나는 끝까지 돈다)를 넘지 않는다.
    /// - [`cancel_timer`](Context::cancel_timer)가 `true`를 돌려준 타이머는 울리지 않는다.
    /// - 핸들러의 어느 메서드 안에서 걸거나 옮겨도 지켜진다. [`Handler::timer`] 안에서도 그렇다. 이미
    ///   지난 기한으로 건 타이머는 스레드의 다른 일이 돌 기회를 가진 뒤에 울린다.
    /// - 같은 주기에 기한이 된 타이머들은 기한이 이른 것부터 울린다. 기한이 같은 타이머 사이의 순서는
    ///   약속하지 않는다.
    ///
    /// 타이머가 걸려 있지 않은 스레드는 일이 없으면 기한 없이 잔다. 걸려 있으면 가장 가까운 기한까지만
    /// 자고, 주기적으로 깨지는 않는다.
    pub fn set_timer(&mut self, deadline: Instant, data: usize) -> TimerId {
        self.timers.set(Some(deadline), Owner::Handler(data))
    }

    /// 지금부터 `delay` 뒤에 울릴 타이머를 건다. 그 밖에는 [`set_timer`](Context::set_timer)와 같다.
    ///
    /// 지금 시각에 `delay`를 더한 값이 [`Instant`]로 나타낼 수 없을 만큼 크면(`Duration::MAX` 등)
    /// 패닉하지 않고, 울리지 않는 타이머를 건다. 번호는 살아 있어서 취소할 수 있고,
    /// [`reset_timer`](Context::reset_timer)로 기한을 주면 그때부터 여느 타이머와 같다.
    pub fn set_timer_after(&mut self, delay: Duration, data: usize) -> TimerId {
        let deadline = Instant::now().checked_add(delay);
        self.timers.set(deadline, Owner::Handler(data))
    }

    /// 타이머를 취소한다. 아직 울리지 않았으면 `true`를 돌려주고, 그 타이머는 울리지 않는다.
    /// 이미 울렸거나 취소된 번호면 아무 일도 하지 않고 `false`를 돌려준다.
    pub fn cancel_timer(&mut self, timer: TimerId) -> bool {
        self.owns(timer) && self.timers.cancel(timer)
    }

    /// 아직 울리지 않은 타이머의 기한을 `deadline`으로 옮긴다. 앞으로도 뒤로도 옮길 수 있고 번호는
    /// 그대로다. 걸 때 준 `data`도 그대로다. 옮겼으면 `true`를 돌려준다. 이미 울렸거나 취소된 번호면
    /// 아무 일도 하지 않고 `false`를 돌려준다.
    ///
    /// 새 타이머를 걸고 옛것을 취소하는 것보다 싸다. 다만 유휴 제한 시간처럼 일이 있을 때마다 기한을
    /// 미뤄야 한다면, 그때마다 옮기지 말고 마지막 활동 시각만 적어 두었다가 타이머가 울릴 때 남은 시간으로
    /// 다시 거는 편이 더 싸다.
    pub fn reset_timer(&mut self, timer: TimerId, deadline: Instant) -> bool {
        self.owns(timer) && self.timers.reset(timer, deadline)
    }

    /// 이 스레드의 번호. 0부터 [`threads`](Context::threads) - 1까지다.
    pub fn thread(&self) -> usize {
        self.thread
    }

    /// 런타임의 스레드 수.
    pub fn threads(&self) -> usize {
        self.handle.threads()
    }

    /// 이 스레드가 고정된 CPU. 고정하지 않았거나 고정에 실패했으면 `None`이다. 핸들러를 만드는 함수가
    /// 불릴 때 이미 고정돼 있다. CPU 번호를 매기는 법은 [`Placement`](crate::Placement)에 적혀 있다.
    pub fn cpu(&self) -> Option<usize> {
        self.cpu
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

    // 핸들러가 등록한 살아 있는 번호이고, 그 번호로 등록한 소스의 OS 번호가 `raw`인지 본다.
    fn check(&self, id: Id, raw: RawSource) -> io::Result<()> {
        if self.sources.get(id) != Some(Kind::Source) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "source id is not registered",
            ));
        }
        if self.sources.raw(id) != Some(raw) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "source is not the one registered under this id",
            ));
        }
        Ok(())
    }

    // 핸들러가 건, 아직 울리지 않은 타이머인지 본다. 런타임이 안에서 쓰는 타이머는 핸들러가 만지지 못한다.
    fn owns(&mut self, timer: TimerId) -> bool {
        matches!(self.timers.owner(timer), Some(Owner::Handler(_)))
    }
}

impl<M> fmt::Debug for Context<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("thread", &self.thread)
            .field("threads", &self.threads())
            .field("cpu", &self.cpu)
            .field("turn_budget", &self.turn_budget)
            .finish_non_exhaustive()
    }
}
