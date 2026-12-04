//! [`Handler`]와, 핸들러가 요청을 넣는 [`Context`], 요청의 결과 [`Completion`].

use crate::buf::{Buf, BufferStats, Buffers};
use crate::handle::Handle;
use crate::poll::socks::Socks;
use crate::shares::Group;
use crate::sock::{check_token, Sock};
use crate::timers::{Owner, TimerId, Timers};
use std::cell::{Ref, RefMut};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// 요청 하나의 결과. 요청 메서드마다 어느 것이 오는지 그 메서드의 문서에 적혀 있다.
#[derive(Debug)]
pub enum Completion {
    /// 받기([`Context::recv`], [`Context::recv_once`])의 결과. `Ok(Some(buf))`면 받은 바이트가 든 버퍼이고, 다
    /// 쓴 뒤 [`Context::release`]로 돌려준다. `Ok(None)`이면 상대가 보내기를 끝냈다(EOF). 둘째 값(`more`)이
    /// 거짓이면 그 받기 요청은 끝났다.
    Recv(io::Result<Option<Buf>>, bool),
    /// 보내기([`Context::send`])의 결과. 보낸 바이트 수이고, 버퍼의 쓰는 범위보다 적을 수 있다. 이 완료를
    /// 받은 뒤부터 그 버퍼를 돌려주거나 다시 보낼 수 있다.
    Sent(io::Result<usize>),
    /// 그 밖의 요청([`Context::connect`], [`Context::cancel_recv`], [`Context::shutdown_write`],
    /// [`Context::close`])의 결과.
    Done(io::Result<()>),
}

/// 스레드 하나의 사용자 코드.
/// [`Builder::start`](crate::Builder::start)에 준 함수가 스레드마다 하나 만들고, 메서드는 모두 그 스레드의
/// 루프에서 불린다. 그래서 `Send`가 아니어도 된다.
///
/// # 전달에 대한 약속
///
/// - 요청마다 마지막 완료가 꼭 하나 온다: `more`가 거짓인 [`Completion::Recv`], 또는 [`Completion::Sent`],
///   [`Completion::Done`].
/// - 완료는 요청 메서드가 돌아간 뒤에 전해진다. 요청 메서드 안에서 핸들러가 다시 불리는 일은 없다.
/// - 루프 한 바퀴에 전하는 완료는 256개까지이고, 남은 것은 기다리지 않고 다음 바퀴에 전한다. 기한이 된
///   타이머, 메시지, 멈춤은 완료가 아무리 쌓여도 밀리지 않는다.
pub trait Handler {
    /// [`Handle::send`](crate::Handle::send)로 이 스레드에 보내는 메시지의 타입.
    type Message: Send + 'static;

    /// `listener`번 리슨 소켓([`Builder::listen`](crate::Builder::listen)을 부른 순서, 0부터)으로 받은 연결
    /// `sock`을 이 스레드가 맡았다. `TCP_NODELAY`는 켜져 있다. 닫는 것은 핸들러의 몫이다([`Context::close`]).
    /// 상대 주소는 [`Context::peer_addr`]로 얻는다.
    fn accepted(&mut self, cx: &mut Context<'_, Self::Message>, listener: usize, sock: Sock);

    /// `listener`번 리슨 소켓에서 연결을 수락하지 못했다. 두 경우에 불린다.
    ///
    /// - 리슨 소켓에서 수락이 실패했다. 리슨 소켓을 가진 스레드에서 불린다. 런타임은 리슨을 그만두지
    ///   않고, 그 리슨 소켓에서 수락을 잠깐(0.5초) 쉬었다가 다시 수락한다. 대기열에 남은 연결은 새 연결이
    ///   더 오지 않아도 그때 수락된다. 파일 디스크립터가 모자란 경우처럼 오류가 이어지는 동안에는 다시
    ///   수락해 볼 때마다, 곧 0.5초에 한 번씩 불린다. 수락에 실패한 그 연결이 어떻게 되는지는 OS에 달렸다.
    ///   파일 디스크립터가 모자랄 때 Linux는 연결을 대기열에 그대로 두지만, macOS는 그 연결을 버린다.
    ///   Windows에서 어떻게 되는지는 확인하지 못했다.
    /// - 받은 연결을 이 스레드의 소켓 표에 넣지 못했다(`TCP_NODELAY`, 등록 실패). 그 연결을 맡은 스레드에서
    ///   불리고, 그 연결만 버려진다. 수락을 쉬지는 않는다.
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

    /// `token`을 실어 넣은 요청의 결과가 왔다.
    fn completed(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        token: u64,
        completion: Completion,
    );

    /// 루프 한 바퀴에서 핸들러에 무엇이든(완료, 수락, 메시지, 타이머) 전했거나 [`Context::request_turn`]이
    /// 있었으면, 그 바퀴의 끝에서 한 번 불린다. 바퀴마다 한 번이면 되는 일(모아 둔 일 처리, 버퍼를 기다리던
    /// 받기 다시 걸기)을 여기서 한다.
    ///
    /// 기본 구현은 아무 일도 하지 않는다.
    fn after_completions(&mut self, cx: &mut Context<'_, Self::Message>) {
        let _ = cx;
    }

    /// [`Handle::send`](crate::Handle::send)로 이 스레드에 보낸 메시지가 도착했다.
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
    /// 지금 런타임은 루프 한 바퀴에서 기한이 된 타이머를 다른 일(이벤트, 수락, 메시지, 완료)보다 먼저 울린다.
    /// 이 순서는 약속이 아니다. 약속하는 것은 기한이 된 타이머가 다른 일에 밀리지 않는다는 것뿐이다.
    ///
    /// 기본 구현은 아무 일도 하지 않는다.
    fn timer(&mut self, cx: &mut Context<'_, Self::Message>, timer: TimerId, data: usize) {
        let _ = (cx, timer, data);
    }
}

/// 요청을 실제로 하는 길.
pub(crate) enum Backend<'a> {
    /// epoll·kqueue·IOCP 위에서 런타임이 읽고 쓰는 길.
    Poll(&'a mut Socks),
    /// io_uring 길: 요청을 링에 넣고 완료 큐에서 결과를 거둔다.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring(&'a mut crate::uring::socks::Socks),
}

// 길의 소켓 표에서 같은 이름의 메서드를 부른다. 두 길의 소켓 표는 요청 메서드의 이름과 모양이 같다.
macro_rules! on_backend {
    ($backend:expr, $socks:ident => $body:expr) => {
        match $backend {
            Backend::Poll($socks) => $body,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring($socks) => $body,
        }
    };
}

/// 핸들러가 런타임에 요청을 넣는 곳. 핸들러의 메서드마다 그 스레드의 것이 넘어온다.
///
/// 요청 메서드(`connect`, `recv`, `recv_once`, `cancel_recv`, `send`, `shutdown_write`, `close`)는 모두 사용자
/// 토큰을 받아 그 요청의 완료와 함께 [`Handler::completed`]에 돌려준다.
///
/// # Panics
///
/// 요청 메서드는 토큰이 [`MAX_TOKEN`](crate::MAX_TOKEN)보다 크면 패닉한다.
///
/// # 그룹과 몫
///
/// 한 스레드가 맡은 소켓을 그룹([`Group`])으로 묶어, 받는 바이트를 그룹의 몫대로 나눌 수 있다
/// ([`create_group`](Context::create_group), [`set_share`](Context::set_share),
/// [`remove_group`](Context::remove_group), [`set_group`](Context::set_group)).
///
/// 1. **소켓과 그룹.** 소켓은 이 스레드의 표에 들 때([`Handler::accepted`]로 받은 연결, 그 자리에서 실패하지
///    않은 [`connect`](Context::connect), [`attach`](Context::attach)) 기본 그룹([`Group::default`])에 들고,
///    [`close`](Context::close)나 [`detach`](Context::detach)로 자리를 떠날 때 그 그룹에서 나간다. 받기를 걸기
///    전에 [`set_group`](Context::set_group)으로 옮긴다.
/// 2. **흐름.** 받기([`recv`](Context::recv), [`recv_once`](Context::recv_once))가 걸린 소켓은 그 받기가 끝날
///    때까지(EOF, 오류, 버퍼 부족, 한 번 받기의 끝, 취소, 닫기) 그 그룹의 흐름 하나다. 흐름이 하나라도 있는
///    그룹을 「흐름 있는 그룹」이라 한다. 기본 그룹도 같다. 만든 그룹 수는 상관없다.
/// 3. **읽는 방식.** 흐름 있는 그룹이 하나 이하이면 몫을 보지 않고, 루프 한 바퀴에 받기가 걸린 소켓마다 한 번씩
///    읽는다. 둘 이상이면 한 바퀴에 읽는 바이트를 512 KiB 남짓(마지막 읽기 하나가 버퍼 하나 미만만큼 넘을 수
///    있다)까지 두고, 그 바이트를 그룹의 몫대로 나눠 읽는다. 소켓 하나는 한 바퀴에 한 번 읽는다. 한 번 읽기는 버퍼
///    하나이고, 직전 읽기가 버퍼를 꽉 채웠으면 버퍼 `read_size / buffer_size`개다
///    ([`Builder::read_size`](crate::Builder::read_size)). 이번
///    바퀴에 읽지 못한 소켓은 다음 바퀴에 먼저 읽는다. 어느 방식이든 핸들러가 받는 완료의 모양은 같고(받은 버퍼마다
///    완료 하나), 방식이 바뀐다고 걸린 연속 받기가 끝나지 않는다.
///
///    io_uring 길은 그룹마다 받기 묶음이 있고, 소켓의 받기는 늘 그 묶음에서 버퍼를 받는다(커널의 multishot
///    받기). 받는 양은 바퀴 끝에 묶음에 채우는 버퍼 수로 정해진다. 흐름 있는 그룹이 하나 이하이면 지난 바퀴에
///    쓴 만큼(묶음이 비면 두 배로, 256개까지) 채우므로 한 바퀴에 소켓 하나에서 버퍼가 여러 개 올 수 있다.
///    둘 이상이면 바퀴당 버퍼 `512 KiB ÷ buffer_size`개(기본 32개)를 몫대로 나눠 채운다. 받기가 걸렸고 지난 바퀴에
///    쓴 것이 없는 그룹 묶음에는 이 예산 밖으로 대기용 버퍼 1개를 둔다. 묶음이 비어 받기가 멈춰도 핸들러에는
///    보이지 않고, 채운 뒤 이어 받는다. 방식이 바뀌어도 걸린 받기는 그대로다. 묶음에 넣어 둔 버퍼는 그 묶음으로
///    걸린 받기가 모두 끝나면 공용 풀로 돌아온다.
/// 4. **나누는 것.** 받은 바이트다. 몫을 나누는 동안 읽을 것이 있는 그룹이 여럿이면 받는 바이트가 몫에
///    비례하고, 하나뿐이면 그 그룹이 다 받는다. 쉬던 그룹은 몫을 모아 두지 못한다.
///    다만 한 바퀴에 소켓 하나는 한 번(많아야 `read_size`, 기본 64 KiB)만 읽는다. 그래서 몫은 읽을 소켓이 한
///    바퀴의 상한을 채울 만큼(기본 512 KiB ÷ 64 KiB = 8개) 넘을 때 작동하고, 바쁜 소켓이 그 그룹 몫의 바이트를
///    채울 만큼 없는 그룹은 몫보다 덜 받을 수 있다.
///
///    io_uring 길은 받은 바이트가 아니라 그 그룹 묶음에 채운 버퍼 수(하나에 `buffer_size`)를 매긴다. 버퍼 하나에
///    그보다 적게 담길 수 있어 바이트는 상한만 지켜진다.
/// 5. **나누지 않는 것.** 핸들러 호출에 걸린 시간은 재지 않는다. 바이트 하나에 드는 일이 무거운 그룹(TLS를
///    쓴다)은 몫보다 CPU를 더 쓴다. 보내기, 타이머, 메시지, 수락은 몫과 상관없이 전해진다.
/// 6. **그룹 버퍼 한도.** 그룹이 받기로 함께 쥘 수 있는 버퍼 수는 `버퍼 수 × 몫 ÷ 흐름 있는 그룹의 몫 합`(1 이상)
///    이다(io_uring 길은 그룹 묶음에 넣어 둔 버퍼도 센다). 흐름 있는 그룹이 하나면 모든 버퍼다. 한도에 이른 그룹의
///    받기는 끝나지 않고 조용히 기다리다가, 그 그룹의 버퍼가 돌아오거나 한도가 올라가면(다른 그룹의 받기가 모두
///    끝나거나 그룹이 없어짐) 이어 받는다. 공용 풀 자체가 바닥났을 때만 `Recv(Err(ENOBUFS), false)`로 끝난다.
///    [`buffer_stats`](Context::buffer_stats)가 그룹의 `held`·`limit`·`deferred`를 준다.
///
///    **받은 [`Buf`]를 쥔 채 메시지의 나머지를 기다리지 않는다.** 큰 메시지는 앱 메모리로 옮기고 `Buf`를 바로
///    돌려준다. 버퍼를 쥔 채 기다리면 그 그룹의 받기는 한도에서 멈추고, 돌려줄 때까지 멈춰 있다. `deferred`가
///    늘면 이 상태다. HAProxy도 같은 장치(`tune.buffers.limit`)에 대해 「오래 모자라면 task가 timeout까지 멈출 수
///    있다」고 경고한다.
///
///    받는 그룹이 많을수록 그룹 하나의 한도는 작다. 기본 버퍼 8192개(128 MiB ÷ 16 KiB)를 같은 몫의 그룹이 나누면:
///
///    | 받는 그룹 수 | 그룹당 한도 |
///    |---|---|
///    | 10 | 819개(약 12.8 MiB) |
///    | 100 | 81개(약 1.3 MiB) |
///
///    모자라면 [`Builder::buffer_memory`](crate::Builder::buffer_memory)를 올린다. io_uring 길은 받기가 걸린 그룹마다
///    대기용 버퍼 하나를 묶음에 넣어 두므로, 동시에 받는 그룹 수는 버퍼 수를 넘을 수 없다.
pub struct Context<'a, M> {
    pub(crate) backend: Backend<'a>,
    pub(crate) buffers: &'a Buffers,
    pub(crate) timers: &'a mut Timers,
    pub(crate) handle: &'a Handle<M>,
    pub(crate) thread: usize,
    pub(crate) cpu: Option<usize>,
    // 이 스레드의 소켓 수를 세는가(Balance::FewestSources).
    pub(crate) count_sources: bool,
}

impl<M> Context<'_, M> {
    /// poll 길의 소켓 표. poll 길의 루프만 부른다.
    pub(crate) fn socks(&mut self) -> &mut Socks {
        match &mut self.backend {
            Backend::Poll(socks) => socks,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(_) => unreachable!("the poll socket table on the io_uring path"),
        }
    }

    fn add_source(&self) {
        if self.count_sources {
            self.handle.add_source(self.thread);
        }
    }

    fn remove_source(&self) {
        if self.count_sources {
            self.handle.remove_source(self.thread);
        }
    }

    /// 받은 연결을 이 스레드의 소켓 표에 넣는다(`TCP_NODELAY`, 등록). 넣으면 소켓 수에 더한다.
    pub(crate) fn adopt(&mut self, stream: mio::net::TcpStream) -> io::Result<Sock> {
        let sock = match &mut self.backend {
            Backend::Poll(socks) => socks.adopt(stream)?,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(_) => {
                unreachable!("the io_uring path never hands a connection to another thread")
            }
        };
        self.add_source();
        Ok(sock)
    }

    /// `addr`에 논블로킹으로 연결을 시작하고 그 소켓의 번호를 돌려준다. 연결이 맺어지거나 실패하면
    /// [`Completion::Done`]이 온다. 맺어지면 `TCP_NODELAY`를 켠다(켜지 못하면 그 오류가 `Done(Err)`로 온다).
    ///
    /// 소켓을 만들지 못하면(그 자리에서 실패하면) 처음부터 죽은 번호를 돌려주고, 그 오류가 `Done(Err)`로 온다.
    /// 맺기에 실패한 소켓(`Done(Err)`가 온 살아 있는 번호)은 핸들러가 [`close`](Context::close)한다.
    ///
    /// 맺어지기 전에도 받기와 보내기를 걸 수 있지만, 보내기는 맺어지기 전에 실패할 수 있다. 맺어졌는지는
    /// `Done(Ok)`로 안다.
    pub fn connect(&mut self, addr: SocketAddr, token: u64) -> Sock {
        check_token(token);
        let (sock, created) = on_backend!(&mut self.backend, socks => socks.connect(addr, token));
        if created {
            self.add_source();
        }
        sock
    }

    /// 연속 받기를 건다. 받을 때마다 `Recv(Ok(Some(buf)), true)`가 오고, `more`가 거짓인 완료(EOF는
    /// `Recv(Ok(None), false)`, 오류, 취소)가 오면 끝난다. 런타임은 루프 한 바퀴에 소켓 하나를 한 번 읽는다(버퍼
    /// 하나, 직전 읽기가 꽉 찼으면 `read_size`만큼 버퍼 여러 개, 받은 버퍼마다 완료 하나). io_uring 길에서는 그
    /// 그룹 묶음에 채운 만큼 한 바퀴에 버퍼가 여러 개 올 수 있다([`Context`]의 「그룹과 몫」 3번).
    ///
    /// 읽을 때 공용 풀에 남은 버퍼가 없으면 `Recv(Err(ENOBUFS), false)`로 끝난다. 런타임은 소켓에 읽을 것이
    /// 남았다는 표시를 그대로 두므로, 버퍼가 돌아온 뒤 다시 걸면 새 데이터가 오지 않아도 곧바로 받는다. 버퍼가
    /// 없는 채로 곧바로 다시 걸면 바퀴마다 `ENOBUFS`로 헛돈다. io_uring 길에서 그룹 묶음만 빈 것은 받기를 끝내지
    /// 않는다(런타임이 채운 뒤 이어 받는다).
    ///
    /// # Panics
    ///
    /// 그 소켓에 받기가 이미 걸려 있으면 패닉한다([`cancel_recv`](Context::cancel_recv)한 받기는 걸려 있지 않은
    /// 것으로 본다).
    pub fn recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.recv(sock, token, false));
    }

    /// 한 번 받기를 건다. 버퍼 하나를 받으면 `Recv(Ok(Some(buf)), false)`로 끝난다. 그 밖에는
    /// [`recv`](Context::recv)와 같다.
    ///
    /// # Panics
    ///
    /// 그 소켓에 받기가 이미 걸려 있으면 패닉한다.
    pub fn recv_once(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.recv(sock, token, true));
    }

    /// 그 소켓에 걸린 받기를 취소한다. 걸린 받기는 `Recv(Err(ECANCELED), false)`로 끝나고, 이 요청은
    /// `Done(Ok(()))`로 끝난다. 걸린 받기가 없으면 이 요청이 `Done(Err(NotFound))`로 끝난다.
    ///
    /// 이 요청 바로 뒤에 같은 소켓에 받기를 다시 걸 수 있다(두 길 모두). io_uring 길에서는 취소가 커널에 닿기
    /// 전에 이미 받은 데이터가 `cancel_recv` 뒤에도 옛 받기의 `Recv(Ok(Some(buf)), true)`로 올 수 있고(poll
    /// 길에서는 없다), 그 뒤에 `ECANCELED`와 `Done`이 온다. 다시 건 받기는 그 뒤에 받기 시작하므로 바이트의
    /// 차례는 지켜진다.
    ///
    /// 취소와 같은 때 소켓 오류(상대의 리셋 등)가 나면 옛 받기가 `ECANCELED`가 아니라 그 오류로 끝날 수 있다(두
    /// 길 모두). 소켓 오류는 한 번 읽으면 지워지므로, 다시 건 받기는 그 오류를 다시 보지 못하고 EOF를 볼 수 있다.
    /// poll 길에서는 그때 이 요청이 `Done(Err(NotFound))`로 끝나고(받기가 오류로 이미 끝났다), io_uring 길에서는
    /// `Done(Ok(()))`로 끝난다.
    pub fn cancel_recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.cancel_recv(sock, token));
    }

    /// `buf`의 쓰는 범위를 보낸다. 보낸 수가 [`Completion::Sent`]로 온다(덜 보낼 수 있다). 그 완료가 올
    /// 때까지 버퍼는 「보내는 중」이라 돌려줄 수 없다. 소켓에 쓸 자리가 있으면 그 자리에서 쓰고, 없으면 쓸
    /// 자리가 날 때 쓴다. 죽은 번호면 `Sent(Err(NotFound))`이고 버퍼는 보내는 중이 되지 않는다.
    ///
    /// # Panics
    ///
    /// 그 소켓에 보내기가 이미 걸려 있으면(앞 보내기의 `Sent`를 받기 전이면) 패닉한다. 소켓마다 진행 중인
    /// 보내기는 하나다. 같은 버퍼가 이미 보내는 중이어도 패닉한다.
    pub fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.send(sock, buf, token));
    }

    /// 보내기를 끝낸다(`shutdown(Write)`, FIN). 결과가 [`Completion::Done`]으로 온다.
    ///
    /// # Panics
    ///
    /// 그 소켓에 보내기가 걸려 있으면 패닉한다.
    pub fn shutdown_write(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.shutdown_write(sock, token));
    }

    /// 소켓을 닫는다. 걸린 요청을 모두 `ECANCELED`로 끝내고, 등록을 해제하고, 소켓을 닫은 뒤 `Done(Ok(()))`가
    /// 온다. 완료는 이 순서로 온다. 번호는 이 자리에서 죽는다. 죽은 번호면 `Done(Err(NotFound))`다.
    ///
    /// io_uring 길에서는 걸린 요청에 취소를 넣고 소켓을 닫는 요청을 링에 넣는다. 취소가 닿기 전에 끝난 보내기,
    /// 맺기, 쓰기 닫기는 그 결과로 끝나고, 받기는 그 사이에 받은 데이터를 버리고 `ECANCELED`(그 전에 EOF나 오류로
    /// 끝났으면 그 결과)로 끝난다. 완료는 poll 길과 같은 차례로 오고, `Done`은 닫기의 결과다.
    pub fn close(&mut self, sock: Sock, token: u64) {
        check_token(token);
        if on_backend!(&mut self.backend, socks => socks.close(sock, token)) {
            self.remove_source();
        }
    }

    /// 다음 바퀴를 기다리지 않게 하고, 다음 바퀴에 [`Handler::after_completions`]를 꼭 부르게 한다. 할 일을
    /// 나눠 할 때 쓴다. 버퍼가 없을 때 다시 해 보려고 쓰면 헛돈다. 버퍼는 다음 완료를 받은 뒤에 다시 해 본다.
    pub fn request_turn(&mut self) {
        on_backend!(&mut self.backend, socks => socks.request_turn());
    }

    /// 보낼 바이트를 담을 빈 버퍼를 꺼낸다. 남은 버퍼가 없으면 `None`이다([`Buffers::alloc`]).
    pub fn alloc(&mut self) -> Option<Buf> {
        self.buffers.alloc()
    }

    /// 버퍼 뒤쪽 빈 곳([`Buffers::spare`]). 서로 다른 버퍼는 함께 빌릴 수 있고, 같은 버퍼를 겹쳐 빌리면
    /// 패닉한다([`Buffers`]의 「빌림」).
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.buffers.spare(buf)
    }

    /// 버퍼의 쓰는 범위([`Buffers::bytes`]).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.buffers.bytes(buf)
    }

    /// 버퍼를 돌려준다([`Buffers::release`]).
    ///
    /// # Panics
    ///
    /// 그 버퍼가 보내는 중이면 패닉한다.
    pub fn release(&mut self, buf: Buf) {
        self.buffers.release(buf);
    }

    /// 공용 풀의 빈 버퍼 수([`Buffers::free`]). io_uring 길은 그룹 묶음에 넣어 둔 버퍼를 빼고 센다.
    pub fn free_buffers(&self) -> usize {
        self.buffers.free()
    }

    /// 그룹의 받기 버퍼 지표: 그 그룹이 받기로 쥔 버퍼 수(`held`), 그 한도(`limit`), 버퍼 때문에 미뤄진 받기 수
    /// (`deferred`). 「그룹과 몫」의 6번.
    ///
    /// 흐름 없는 그룹의 `limit`는 그 그룹이 지금 받기를 걸면 받을 한도다.
    ///
    /// # Errors
    ///
    /// 죽은 그룹 번호면 [`NotFound`](io::ErrorKind::NotFound)다.
    pub fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        on_backend!(&self.backend, socks => socks.buffer_stats(group))
    }

    /// 스레드 전체의 받기 버퍼 지표. `limit`는 스레드의 버퍼 수이고, `deferred`는 없어진 그룹의 것도 센다.
    pub fn buffer_stats_total(&self) -> BufferStats {
        on_backend!(&self.backend, socks => socks.buffer_stats_total())
    }

    /// 이 스레드의 버퍼를 콜백 밖에서 다루는 손잡이.
    pub fn buffers(&self) -> Buffers {
        self.buffers.clone()
    }

    /// 상대의 주소. 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)다.
    pub fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        on_backend!(&self.backend, socks => socks.peer_addr(sock))
    }

    /// 이쪽의 주소. 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound)다.
    pub fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        on_backend!(&self.backend, socks => socks.local_addr(sock))
    }

    /// 소켓을 이 스레드의 표에서 떼어 표준 라이브러리의 연결로 돌려준다. 등록을 해제하고 번호는 죽는다.
    /// 소켓은 논블로킹 그대로다. 다른 스레드로 메시지에 실어 보내 [`attach`](Context::attach)로 붙인다.
    ///
    /// # Errors
    ///
    /// 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound), 걸린 요청(받기, 보내기, 맺는 중인 연결)이 있으면
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy)이고, 아무것도 바꾸지 않는다. 등록 해제가 실패하면 소켓은
    /// 닫히고 번호는 죽으며 그 오류를 돌려준다.
    /// io_uring 길은 받기를 취소했거나 쓰기를 닫은 직후에도 그 마지막 완료가 올 때까지 `ResourceBusy`다(poll 길은
    /// 그 자리에서 끝난다).
    pub fn detach(&mut self, sock: Sock) -> io::Result<std::net::TcpStream> {
        let (detached, removed) = on_backend!(&mut self.backend, socks => socks.detach(sock));
        if removed {
            self.remove_source();
        }
        detached
    }

    /// 표준 라이브러리의 연결을 이 스레드의 표에 붙이고 번호를 돌려준다. 논블로킹으로 바꾼다.
    ///
    /// # Errors
    ///
    /// 논블로킹으로 바꾸지 못했거나 등록하지 못하면 그 오류를 돌려준다. 그때 소켓은 닫힌다.
    pub fn attach(&mut self, stream: std::net::TcpStream) -> io::Result<Sock> {
        let sock = on_backend!(&mut self.backend, socks => socks.attach(stream))?;
        self.add_source();
        Ok(sock)
    }

    /// 몫이 `share`인 그룹을 이 스레드에 만든다. 몫은 1부터 [`MAX_SHARE`](crate::MAX_SHARE)까지다. 그룹
    /// 번호는 그것을 만든 스레드에서만 뜻이 있다. 나누는 것은 받은 바이트다([`Context`]의 「그룹과 몫」).
    /// 한 바퀴에 소켓 하나는 한 번만 읽으므로, 바쁜 소켓이 적은 그룹은 몫보다 덜 받을 수 있다.
    ///
    /// # Errors
    ///
    /// 몫이 범위 밖이면 [`InvalidInput`](io::ErrorKind::InvalidInput)이고 그룹을 만들지 않는다.
    /// io_uring 길에서는 스레드에서 만든 그룹이 이미 65535개면(기본 그룹 따로)
    /// [`OutOfMemory`](io::ErrorKind::OutOfMemory)(문구 `too many groups on this thread`)이고, 그룹의 받기 묶음을
    /// 등록하지 못하면 그 오류다. 받기가 걸린 그룹마다 대기용 버퍼를 1개 쥐므로 동시에 받기가 걸린 그룹 수는
    /// 스레드의 버퍼 수를 넘을 수 없다.
    pub fn create_group(&mut self, share: u32) -> io::Result<Group> {
        on_backend!(&mut self.backend, socks => socks.create_group(share))
    }

    /// 그룹의 몫을 바꾼다. 이 뒤에 매기는 바이트부터 새 몫으로 나눈다. 기본 그룹([`Group::default`])도 바꿀
    /// 수 있다.
    ///
    /// # Errors
    ///
    /// 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound), 몫이 범위 밖이면
    /// [`InvalidInput`](io::ErrorKind::InvalidInput)이고 아무것도 바꾸지 않는다.
    pub fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.set_share(group, share))
    }

    /// 그룹을 없앤다. 이 뒤 `group`은 죽은 번호다.
    ///
    /// # Errors
    ///
    /// 죽은 번호면 [`NotFound`](io::ErrorKind::NotFound), 기본 그룹이면
    /// [`InvalidInput`](io::ErrorKind::InvalidInput), 그 그룹에 소켓이 남아 있으면
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy)이고 아무것도 바꾸지 않는다. 소켓은
    /// [`close`](Context::close)나 [`detach`](Context::detach)로 자리를 떠나거나
    /// [`set_group`](Context::set_group)으로 옮겨야 그룹을 떠난다.
    pub fn remove_group(&mut self, group: Group) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.remove_group(group))
    }

    /// 소켓을 `group`으로 옮긴다. 같은 그룹이면 아무 일도 하지 않는다. 소켓은 처음에 기본 그룹에 들어 있다.
    /// 받기를 걸기 전에 부른다.
    ///
    /// # Errors
    ///
    /// 죽은 번호의 소켓이나 그룹이면 [`NotFound`](io::ErrorKind::NotFound), 그 소켓에 받기가 걸려 있거나 이번
    /// 바퀴에 읽을 소켓으로 남아 있으면(받기를 취소한 바로 뒤일 수 있다)
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy)이고 아무것도 바꾸지 않는다. 받기가 걸린 소켓을 옮기면
    /// 그룹마다의 흐름 수가 어긋나고, 옛 그룹의 큐에 남은 소켓은 그 그룹을 없앨 때 버려지기 때문이다.
    /// 받기가 걸린 소켓을 죽은 그룹으로 옮기려 하면 `ResourceBusy`다.
    pub fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.set_group(sock, group))
    }

    /// `deadline`에 한 번 울릴 타이머를 이 스레드에 건다. 울리면 [`Handler::timer`]가 돌려받은 번호와
    /// `data`로 불린다. 타이머는 건 스레드에서만 울리고, 다른 스레드의 타이머를 만지는 길은 없다.
    ///
    /// `data`는 런타임이 뜻을 모르고 그대로 돌려주는 값이다. 타이머가 무엇의 것인지(연결 표의 자리 번호
    /// 등)를 실어 두면, 핸들러가 번호에서 상태를 찾는 표를 따로 둘 필요가 없다. 옮겨도
    /// ([`reset_timer`](Context::reset_timer)) 값은 그대로다.
    ///
    /// # 보장
    ///
    /// - 많아야 한 번 울린다. 울리거나 취소되면 번호는 죽는다.
    /// - 기한 전에는 울리지 않는다. 얼마나 늦게 울리는지는 약속하지 않는다. 다만 스레드는 루프 한 바퀴를
    ///   돌 때마다 기한이 된 타이머를 살피므로, 완료나 요청한 차례로 바쁜 스레드에서도 타이머가 밀리지
    ///   않는다. 늦어지는 폭은 그 스레드가 한 바퀴에 하는 일만큼이다.
    /// - [`cancel_timer`](Context::cancel_timer)가 `true`를 돌려준 타이머는 울리지 않는다.
    /// - 핸들러의 어느 메서드 안에서 걸거나 옮겨도 지켜진다. [`Handler::timer`] 안에서도 그렇다. 이미
    ///   지난 기한으로 건 타이머는 스레드의 다른 일이 돌 기회를 가진 뒤에 울린다.
    /// - 같은 바퀴에 기한이 된 타이머들은 기한이 이른 것부터 울린다. 기한이 같은 타이머 사이의 순서는
    ///   약속하지 않는다.
    ///
    /// 타이머가 걸려 있지 않은 스레드는 일이 없으면 기한 없이 잔다. 걸려 있으면 가장 가까운 기한까지만
    /// 자고, 주기적으로 깨지는 않는다. 다만 실제 메모리가 붙은 버퍼가 4 MiB를 넘는 동안에는 10초마다 한 번 깨어
    /// 쓰지 않는 메모리를 살피고, 돌려줄 것이 있는 동안에는 10 ms마다 깬다([`Builder::buffer_memory`]).
    ///
    /// [`Builder::buffer_memory`]: crate::Builder::buffer_memory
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

    /// 이 스레드의 번호. 0부터 [`threads`](Context::threads) 미만이다.
    pub fn thread(&self) -> usize {
        self.thread
    }

    /// 런타임의 스레드 수.
    pub fn threads(&self) -> usize {
        self.handle.threads()
    }

    /// 이 스레드가 고정된 CPU. 고정하지 않았거나 고정에 실패했으면 `None`이다.
    pub fn cpu(&self) -> Option<usize> {
        self.cpu
    }

    /// 스레드에 메시지를 보내고 런타임을 멈추는 손잡이.
    pub fn handle(&self) -> &Handle<M> {
        self.handle
    }

    /// 이 스레드가 `io_uring_enter`를 부른 횟수. poll 길은 0이다. 테스트가 루프가 헛돌지 않는지 보는 데 쓴다.
    #[doc(hidden)]
    pub fn enters(&self) -> u64 {
        match &self.backend {
            Backend::Poll(_) => 0,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(socks) => socks.enters(),
        }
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
            .finish_non_exhaustive()
    }
}
