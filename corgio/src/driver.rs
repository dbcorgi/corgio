//! 스레드 하나의 이벤트 루프. 스레드는 자기 Poll 하나를 혼자 쓴다.
//!
//! 한 주기는 Poll에서 이벤트 묶음을 받고, 기한이 된 타이머를 울리고, 그 묶음의 이벤트를 전하거나 큐에
//! 넣고, 메시지 큐에서 상한까지 꺼내고, 큐에 들어간 일을 한 조각 돌린다.
//!
//! 그룹이 기본 그룹 하나뿐인 스레드에서는 나눌 것이 없다. 이벤트는 받은 자리에서 바로 전하고, 큐에 들어가는
//! 것은 요청된 차례뿐이다(마지막 그룹을 없애기 전에 큐에 들어간 이벤트가 있었다면 그것도 큐에서 전해진다). 한
//! 조각은 조각을 시작할 때 큐에 들어 있던 일을 한 번씩 돌리는 것이고, 도는 동안 요청된 차례는 다음 주기로
//! 넘어간다. 시계는 읽지 않는다.
//!
//! 그룹을 만든 스레드에서는 이벤트도 그 소스의 그룹 큐에 들어간다. 조각 안에서는 일을 하나 돌릴 때마다
//! 걸린 시간을 그 그룹에 매기고 다음에 일할 그룹을 몫에 따라 다시 고른다(`shares`). 한 조각은 조각을
//! 시작할 때 큐에 들어 있던 수까지, 그리고 [`SLICE`] 시간까지다. 조각이 끝나면 큐에 일이 남아 있어도 Poll로
//! 돌아간다. 그래서 큐에 들어간 일이 아무리 많아도, 타이머와 메시지와 멈춤 표시를 살피는 일과 새 이벤트를 큐에
//! 넣는 일은 한 조각과 돌고 있던 일 하나보다 오래 밀리지 않는다. 큐에 들어간 이벤트가 언제 전해지는지는 그
//! 그룹의 몫과 큐 순서에 달렸다.
//!
//! 어느 쪽인지는 일을 하나 전할 때마다 그룹 수를 보고 정한다. 그래서 첫 그룹은 한 주기의 어디에서
//! 생기든(타이머, 받은 자리에서 전하는 이벤트, 메시지, 조각 안의 일) 그 호출이 돌아간 뒤의 일부터 위의
//! 방식이 된다. 같은 묶음의 남은 이벤트는 큐에 들어가고, 조각의 남은 일에는 시간이 매겨지고 시간의 상한이
//! 걸린다. 그 호출 자체는 시간을 재기 전에 시작했으므로 어느 그룹에도 매겨지지 않는다.
//!
//! 타이머는 주기마다 살핀다. 이벤트나 차례로 바쁜 스레드도 주기를 돌 때마다 기한이 된 타이머를 울리고,
//! 일이 없는 스레드는 가장 가까운 기한까지만 잔다.
//!
//! 한 주기 안의 순서(기한이 된 타이머, 받은 자리에서 전하는 이벤트, 메시지, 큐에 들어간 일)는 지금 구현이 그렇다는
//! 것이지 약속이 아니다. 약속하는 것은 기한이 된 타이머가 다른 일에 밀리지 않는다는 것뿐이다.
//!
//! 멈춤 표시는 Poll에서 돌아온 직후에만 본다. 한 주기를 돌던 스레드는 그 주기를 마저 돌고 끝난다.

use crate::handle::{Handle, Mail, Remote, Wake};
use crate::handler::{Context, Handler};
use crate::listen::{self, Listener};
use crate::shares::Group;
use crate::sources::{Id, Kind, Ready, Sources, Work};
use crate::timers::{Owner, Timers};
use mio::{Events, Poll, Token, Waker};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

// waker의 토큰. 자리 번호 부분이 u32::MAX라서 등록 번호와 겹치지 않는다(sources::Sources::insert).
pub(crate) const WAKER: Token = Token(usize::MAX);

// 한 주기에 메시지 큐에서 꺼내는 메시지 수의 상한. 메시지가 몰려와도 같은 스레드의 다른 일이 밀리지 않게 한다.
pub(crate) const INBOX_BATCH: usize = 256;

// 그룹을 만든 스레드가 한 주기에 큐에 들어간 일을 돌리는 시간의 상한. 이 시간이 지나면 큐에 일이 남아 있어도
// Poll로 돌아가 새 이벤트와 타이머, 메시지를 살핀다. 방금 준비된 소스는 Poll을 거쳐야 큐에 들어가므로, 일이 드문
// 그룹의 이벤트가 일이 몰린 그룹 뒤에서 기다리는 시간도 이 값에 묶인다. 짧을수록 빨리 살피지만 Poll을
// 부르는 횟수가 는다. Seastar가 Poll 사이에 태스크를 돌리는 시간의 기본값(`reactor_options::task_quota_ms`,
// "Max time (ms) between polls", 0.5)과 같은 값이다.
const SLICE: Duration = Duration::from_micros(500);

// Poll에서 한 번에 기다리는 시간의 상한(약 11.6일). macOS의 kevent는 기다릴 시간이 너무 길면 EINVAL을
// 돌려준다. Go 런타임이 kqueue에서 같은 이유로 같은 값(1e6초)에서 자른다(runtime/netpoll_kqueue.go).
// 가장 가까운 기한이 이보다 먼 스레드는 이 간격마다 한 번 깨어, 울릴 것이 없음을 보고 다시 잔다. Windows도
// 이 값으로 충분하다. `mio`는 IOCP에 기다릴 시간을 밀리초(u32)로 넘기고 `u32::MAX`밀리초(약 49.7일)에서
// 자르는데, 그 값은 Windows에서 "기한 없이"(INFINITE)라는 뜻이다. 이 상한(10억 밀리초)은 그보다 작다.
const MAX_POLL_WAIT: Duration = Duration::from_secs(1_000_000);

#[cfg(test)]
thread_local! {
    /// 이 스레드의 루프가 Poll에서 돌아온 횟수. 일이 없는 스레드가 깨지 않는지 테스트가 본다.
    pub(crate) static WAKEUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// 스레드 하나의 자리: 그 스레드가 쓸 Poll과 메시지 큐의 받는 쪽 끝.
pub(crate) struct Seat<M> {
    pub(crate) poll: Poll,
    pub(crate) inbox: Receiver<Mail<M>>,
}

/// 스레드 하나의 자리와, 다른 스레드가 그 스레드에 메시지를 넣고 깨우는 데 쓰는 창구를 만든다.
/// Poll 하나에 waker는 하나만 둘 수 있다.
pub(crate) fn seat<M>() -> io::Result<(Seat<M>, Remote<M>)> {
    let poll = Poll::new()?;
    let waker = Wake::Mio(Waker::new(poll.registry(), WAKER)?);
    let (sender, inbox) = mpsc::channel();
    Ok((Seat { poll, inbox }, Remote { sender, waker }))
}

pub(crate) struct Driver<M> {
    poll: Poll,
    events: Events,
    sources: Sources,
    timers: Timers,
    // 이 스레드에 놓인 리슨 소켓.
    listeners: Vec<Listener>,
    inbox: Receiver<Mail<M>>,
    handle: Handle<M>,
    thread: usize,
    turn_budget: usize,
    // 이 스레드에 등록된 소켓 수를 세는가(Balance::FewestSources).
    count_sources: bool,
}

impl<M> Driver<M> {
    pub(crate) fn new(
        seat: Seat<M>,
        handle: Handle<M>,
        thread: usize,
        event_capacity: usize,
        turn_budget: usize,
        count_sources: bool,
    ) -> Driver<M> {
        Driver {
            poll: seat.poll,
            events: Events::with_capacity(event_capacity),
            sources: Sources::default(),
            timers: Timers::default(),
            listeners: Vec::new(),
            inbox: seat.inbox,
            handle,
            thread,
            turn_budget,
            count_sources,
        }
    }

    /// 리슨 소켓을 이 스레드의 Poll에 등록한다.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let id = self
            .sources
            .insert(
                Kind::Listener(self.listeners.len()),
                listener.raw(),
                Group::default(),
            )
            .expect("a new listening socket is not registered yet");
        listener.register(self.poll.registry(), id)?;
        self.listeners.push(listener);
        Ok(())
    }

    /// 이 스레드의 핸들러를 만들고, 런타임이 멈출 때까지 루프를 돈다. 돌아갈 때 핸들러가 먼저 버려지고
    /// 그 뒤에 Poll이 닫힌다. `cpu`는 이 스레드가 고정된 CPU다.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        // 나중에 선언한 것이 먼저 버려지므로 Poll을 맨 앞에, 핸들러를 그 뒤에 둔다.
        let Driver {
            mut poll,
            mut events,
            mut sources,
            mut timers,
            mut listeners,
            inbox,
            handle,
            thread,
            turn_budget,
            count_sources,
        } = self;
        let mut handler = factory(&mut Context {
            registry: poll.registry(),
            sources: &mut sources,
            timers: &mut timers,
            handle: &handle,
            thread,
            cpu,
            turn_budget,
            count_sources,
        });
        // 메시지 큐에 아직 꺼내지 않은 메시지가 있을 수 있는가.
        let mut mail_pending = false;
        loop {
            let busy = sources.shares.queued() > 0 || mail_pending;
            let timeout = poll_timeout(busy, timers.next_deadline());
            wait(&mut poll, &mut events, timeout)?;
            #[cfg(test)]
            WAKEUPS.with(|wakeups| wakeups.set(wakeups.get() + 1));
            if handle.is_stopped() {
                return Ok(());
            }
            let mut cx = Context {
                registry: poll.registry(),
                sources: &mut sources,
                timers: &mut timers,
                handle: &handle,
                thread,
                cpu,
                turn_budget,
                count_sources,
            };

            // 기한이 된 타이머를 기한 순으로 울린다. 울리는 동안 걸리거나 옮겨진 타이머는 기한이 이미
            // 지났더라도 다음 주기에 울린다. 그래서 타이머가 타이머를 거듭 걸어도 다른 일이 밀리지 않는다.
            if cx.timers.next_deadline().is_some() {
                cx.timers.collect_due(Instant::now());
                while let Some((timer, owner)) = cx.timers.next_due() {
                    match owner {
                        Owner::Handler(data) => handler.timer(&mut cx, timer, data),
                        // 아래에서 큐에 들어간 일을 돌릴 때 돈다.
                        Owner::Turn(id) => cx.sources.request_turn(id),
                        Owner::ListenRetry(_) => {
                            unreachable!("the readiness loop never sets a listen retry")
                        }
                    }
                }
            }

            // 그룹이 기본 그룹 하나뿐이면 이벤트를 받은 자리에서 전한다. 그룹을 만든 스레드에서는 그
            // 소스의 그룹 큐에 넣는다. 이벤트를 전하다가 첫 그룹이 생기면 이 묶음의 남은 이벤트부터 큐에
            // 넣는다. 어느 쪽이든 같은 묶음의 앞선 일을 처리하다가 등록이 해제된 소스의 이벤트는 전해지지
            // 않는다.
            for event in events.iter() {
                if event.token() == WAKER {
                    mail_pending = true;
                    continue;
                }
                let id = Id::from_token(event.token());
                let ready = Ready::from_event(event);
                if cx.sources.shares.groups() > 1 {
                    cx.sources.ready(id, ready);
                } else if let Some(kind) = cx.sources.get(id) {
                    let work = Work {
                        id,
                        kind,
                        turn: false,
                        ready: Some(ready),
                    };
                    dispatch(work, &mut handler, &mut cx, &mut listeners);
                }
            }

            if mail_pending {
                mail_pending = open_mail(&inbox, &mut handler, &mut cx);
            }

            run_slice(&mut handler, &mut cx, &mut listeners);
        }
    }
}

/// 큐에 들어간 일을 한 조각 돌린다: 지금 큐에 들어 있는 수까지. 그래서 도는 동안 큐에 들어간 것은 그룹이 하나뿐이면
/// 다음 주기로 넘어간다.
///
/// 그룹을 만든 스레드에서는 일을 하나 돌릴 때마다 거기에 걸린 시간을 그 일의 그룹에 매기고, [`SLICE`]
/// 시간이 지나면 큐에 일이 남아 있어도 조각을 끝낸다. 시계는 조각에서 한 번, 일이 끝날 때마다 한 번
/// 읽는다. 앞의 일이 끝난 시각이 다음 일이 시작한 시각이다. 조각을 도는 중에 첫 그룹이 생기면 그
/// 뒤의 일부터 그렇게 한다.
fn run_slice<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listeners: &mut [Listener],
) {
    let mut left = cx.sources.shares.queued();
    // 지금 도는 일이 시작한 시각과 조각이 끝나는 시각. 그룹을 만든 스레드에서만 잰다.
    let mut clock: Option<(Instant, Instant)> = None;
    while left > 0 {
        left -= 1;
        if clock.is_none() && cx.sources.shares.groups() > 1 {
            let start = Instant::now();
            clock = Some((start, start + SLICE));
        }
        // 큐에 들어간 뒤에 등록이 해제된 번호는 건너뛴다.
        let Some(work) = cx.sources.pop() else {
            continue;
        };
        dispatch(work, handler, cx, listeners);
        if let Some((start, end)) = &mut clock {
            let done = Instant::now();
            let spent = done.duration_since(*start).as_nanos();
            cx.sources
                .shares
                .charge(u64::try_from(spent).unwrap_or(u64::MAX));
            if done >= *end {
                return;
            }
            *start = done;
        }
    }
}

/// 소스 하나에 기다리던 일을 전한다. 요청된 차례와 준비 이벤트가 함께 있으면 차례를 먼저 전하고 곧바로
/// 이벤트를 전한다. 이 순서는 `Handler::ready`의 문서에 적혀 있고, 핸들러가 거기에 맞춰 예산을 아낀다.
fn dispatch<H: Handler>(
    work: Work,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listeners: &mut [Listener],
) {
    match work.kind {
        Kind::Source => {
            if work.turn {
                handler.turn(cx, work.id);
            }
            if let Some(ready) = work.ready {
                // 앞의 차례에서 등록이 해제됐으면 이벤트는 전하지 않는다.
                if !work.turn || cx.sources.get(work.id).is_some() {
                    handler.ready(cx, work.id, ready);
                }
            }
        }
        // 소스가 없는 자리에는 차례만 온다.
        Kind::Token => handler.turn(cx, work.id),
        // 리슨 소켓은 이벤트든 차례든 연결을 수락한다.
        Kind::Listener(at) => listeners[at].turn(work.id, handler, cx),
    }
}

/// Poll에서 기다릴 시간. 차례나 메시지가 남아 있으면(`busy`) 기다리지 않고 살펴보기만 한다. 없으면 가장
/// 가까운 타이머 기한까지 기다리고, 타이머도 없으면 이벤트가 올 때까지 기한 없이 잔다(`None`).
pub(crate) fn poll_timeout(busy: bool, next_deadline: Option<Instant>) -> Option<Duration> {
    if busy {
        return Some(Duration::ZERO);
    }
    next_deadline.map(|deadline| wait_until(deadline, Instant::now()))
}

/// 지금이 `now`일 때 `deadline`까지 Poll에서 기다릴 시간.
///
/// 남은 시간은 올리거나 깎지 않고 그대로 넘긴다. 이미 지난 기한은 0이 된다. `mio`는 epoll과 IOCP에서
/// 이 값을 밀리초로 올림하고(0은 0 그대로다), kqueue에서는 나노초까지 그대로 넘긴다. 그래서 1밀리초가
/// 안 되는 나머지가 0으로 깎여 기한까지 헛도는 일이 없다. epoll에서는 올림한 만큼(1밀리초 미만) 늦게
/// 깨고, IOCP에서는 시스템 타이머 눈금(보통 15.6밀리초)까지 늦게 깬다. 일찍 깨더라도 타이머는 지금
/// 시각이 기한 이상일 때만 울리므로(`Timers::collect_due`) 기한 전에 울리지 않는다.
///
/// 다만 [`MAX_POLL_WAIT`]보다 오래 기다리지는 않는다. 그 뒤에 깨어 기한이 아직 멀면 다시 잔다.
fn wait_until(deadline: Instant, now: Instant) -> Duration {
    deadline.saturating_duration_since(now).min(MAX_POLL_WAIT)
}

/// Poll에서 이벤트 묶음을 받는다.
pub(crate) fn wait(
    poll: &mut Poll,
    events: &mut Events,
    timeout: Option<Duration>,
) -> io::Result<()> {
    after_poll(poll.poll(events, timeout))
}

/// poll의 결과를 한 주기의 결과로 바꾼다. 신호로 끊긴 것(EINTR)은 오류가 아니라 이벤트 없이 깬 것으로
/// 친다. `mio`는 시스템 콜을 부르기 전에 묶음을 비우므로 이때 묶음은 비어 있다.
///
/// 여기서 같은 제한 시간으로 poll을 다시 부르면 안 된다. 제한 시간은 끊기기 전에 잰 것이라, 다시 부를
/// 때마다 타이머가 그만큼씩 늦어지고 신호가 잦으면 영영 울리지 않는다. 루프로 돌아가 기한이 된 타이머를
/// 살피고 제한 시간을 다시 재게 한다.
fn after_poll(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == ErrorKind::Interrupted => Ok(()),
        result => result,
    }
}

/// 메시지 큐에서 상한까지 꺼내 핸들러에 준다. 상한을 채워 메시지가 남아 있을 수 있으면 `true`를 돌려준다.
fn open_mail<H: Handler>(
    inbox: &Receiver<Mail<H::Message>>,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
) -> bool {
    for _ in 0..INBOX_BATCH {
        match inbox.try_recv() {
            Ok(Mail::Accepted {
                listener,
                stream,
                peer,
            }) => {
                // 보낸 스레드가 이 스레드의 셈에 미리 더해 둔 연결이다. 핸들러가 등록하면 다시 더해진다.
                if cx.count_sources {
                    cx.handle.remove_source(cx.thread);
                }
                listen::deliver(handler, cx, listener, stream, peer)
            }
            Ok(Mail::Message(message)) => handler.message(cx, message),
            // 비었다. 보내는 쪽 끝은 이 스레드의 손잡이도 갖고 있으므로 끊기는 일은 없다.
            Err(_) => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::{after_poll, poll_timeout, wait_until, MAX_POLL_WAIT, WAKEUPS};
    use crate::{Builder, Context, Handler, Id, Ready, TimerId};
    use std::io::{self, ErrorKind};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(10);

    #[test]
    fn interrupted_poll_ends_the_wait_instead_of_repeating_it() {
        // 신호로 끊긴 poll은 이벤트 없이 깬 것이다. 루프가 타이머를 살피고 제한 시간을 다시 잰다.
        assert!(after_poll(Err(ErrorKind::Interrupted.into())).is_ok());
        assert!(after_poll(Ok(())).is_ok());
        // 그 밖의 오류는 그대로 올라가 스레드를 끝낸다.
        let error = after_poll(Err(io::Error::from_raw_os_error(9))).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(9));
    }

    #[test]
    fn poll_waits_until_the_nearest_deadline_but_not_too_long() {
        let now = Instant::now();
        // 남은 시간은 올리거나 깎지 않는다. 지난 기한은 0이다.
        let remainder = Duration::new(3, 123_456_789);
        assert_eq!(wait_until(now + remainder, now), remainder);
        assert_eq!(wait_until(now, now + remainder), Duration::ZERO);
        // 먼 기한(10년 뒤)은 상한에서 잘린다.
        let years = Duration::from_secs(10 * 365 * 24 * 3600);
        assert_eq!(wait_until(now + years, now), MAX_POLL_WAIT);
        assert_eq!(MAX_POLL_WAIT, Duration::from_secs(1_000_000));

        // 일이 남아 있으면 기다리지 않고, 타이머가 없으면 기한 없이 잔다.
        assert_eq!(poll_timeout(true, Some(now + years)), Some(Duration::ZERO));
        assert_eq!(poll_timeout(true, None), Some(Duration::ZERO));
        assert_eq!(poll_timeout(false, None), None);
    }

    enum Ask {
        // 이 스레드가 Poll에서 돌아온 횟수를 알려 달라.
        Wakeups,
        // 이만큼 뒤에 울릴 타이머를 걸어라.
        SetTimer(Duration),
    }

    struct Probe {
        wakeups: mpsc::Sender<usize>,
        fired: mpsc::Sender<()>,
    }

    impl Handler for Probe {
        type Message = Ask;

        fn ready(&mut self, _cx: &mut Context<'_, Ask>, _id: Id, _ready: Ready) {}

        fn message(&mut self, cx: &mut Context<'_, Ask>, ask: Ask) {
            match ask {
                Ask::Wakeups => self.wakeups.send(WAKEUPS.get()).unwrap(),
                Ask::SetTimer(delay) => {
                    cx.set_timer_after(delay, 0);
                }
            }
        }

        fn timer(&mut self, _cx: &mut Context<'_, Ask>, _timer: TimerId, _data: usize) {
            self.fired.send(()).unwrap();
        }
    }

    #[test]
    fn idle_thread_sleeps_until_the_nearest_deadline_without_waking() {
        let (wakeups, wakeup_counts) = mpsc::channel();
        let (fired, fires) = mpsc::channel();
        let runtime = Builder::new()
            .threads(1)
            .start(move |_cx| Probe {
                wakeups: wakeups.clone(),
                fired: fired.clone(),
            })
            .unwrap();
        // 잠든 스레드에 물으면 스레드는 꼭 한 번 깬다. 먼저 잠들 시간을 준다. 스레드가 아직 돌고 있을 때
        // 보내면, 메시지는 돌던 주기가 가져가고 깨우기는 다음 주기를 한 번 헛돌게 해서 수가 어긋난다.
        let ask = || {
            thread::sleep(Duration::from_millis(50));
            runtime.handle().send(0, Ask::Wakeups).unwrap();
            wakeup_counts.recv_timeout(TIMEOUT).unwrap()
        };

        // 타이머가 없으면 기한 없이 잔다. 쉬는 동안 늘어난 것은 두 번째 물음 때문에 깬 한 번뿐이다.
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // 먼 기한의 타이머가 걸려 있어도 그때까지 깨지 않는다(주기적으로 깨지 않는다).
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_secs(3600)))
            .unwrap();
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // 가까운 기한까지는 헛돌지 않고 잔다. 기한에는 1밀리초가 안 되는 나머지를 둔다. 헛돌았다면
        // 수천 번을 깼을 것이다. 깨는 것은 타이머 때문에 한 번(OS가 조금 일찍 깨우면 한두 번 더)과
        // 마지막 물음 한 번이다.
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_micros(400_300)))
            .unwrap();
        let before = ask();
        fires.recv_timeout(TIMEOUT).unwrap();
        let woke = ask() - before;
        assert!(woke <= 4, "woke {woke} times");

        runtime.stop();
        runtime.join().unwrap();
    }
}
