//! 스레드 하나의 이벤트 루프. 스레드는 자기 Poll 하나를 혼자 쓴다.
//!
//! 한 바퀴는 Poll에서 이벤트 묶음을 받고, 기한이 된 타이머를 울리고, 그 묶음의 소식을 전하고,
//! 우편함에서 상한까지 꺼내고, 그때 청해져 있는 차례를 돌린다. 차례를 돌리는 동안 새로 청해진 차례는
//! 다음 바퀴로 넘어간다. 그래서 청한 차례는 그 스레드의 다른 일이 돌 기회를 가진 뒤에 꼭 한 번
//! 전해진다. 차례들 사이의 순서는 약속이 아니다.
//!
//! 타이머는 바퀴마다 살핀다. 소식이나 차례로 바쁜 스레드도 바퀴를 돌 때마다 기한이 된 타이머를 울리고,
//! 일이 없는 스레드는 가장 가까운 기한까지만 잔다.
//!
//! 한 바퀴 안의 순서(기한이 된 타이머, 준비 소식, 우편, 청한 차례)는 지금 구현이 그렇다는 것이지
//! 약속이 아니다. 약속하는 것은 기한이 된 타이머가 다른 일에 밀려 굶지 않는다는 것뿐이다.
//!
//! 멈춤 표시는 Poll에서 돌아온 직후에만 본다. 한 바퀴를 돌던 스레드는 그 바퀴를 마저 돌고 끝난다.

use crate::handle::{Handle, Mail, Remote};
use crate::handler::{Context, Handler, Ready};
use crate::net::{self, Listener};
use crate::sources::{Id, Kind, Sources};
use crate::timers::{Owner, Timers};
use mio::{Events, Poll, Token, Waker};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

// 깨우개의 토큰. 자리 번호 부분이 u32::MAX라서 등록 번호와 겹치지 않는다(sources::Sources::insert).
const WAKER: Token = Token(usize::MAX);

// 한 바퀴에 우편함에서 꺼내는 우편 수의 상한. 우편이 몰려와도 같은 스레드의 다른 일이 굶지 않게 한다.
const INBOX_BATCH: usize = 256;

// Poll에서 한 번에 기다리는 시간의 상한(약 11.6일). 맥의 kevent는 기다릴 시간이 너무 길면 EINVAL을
// 돌려준다. Go 런타임이 kqueue에서 같은 까닭으로 같은 값(1e6초)에서 자른다(runtime/netpoll_kqueue.go).
// 가장 가까운 기한이 이보다 먼 스레드는 이 간격마다 한 번 깨어, 울릴 것이 없음을 보고 다시 잔다.
const MAX_POLL_WAIT: Duration = Duration::from_secs(1_000_000);

#[cfg(test)]
thread_local! {
    /// 이 스레드의 루프가 Poll에서 돌아온 횟수. 일이 없는 스레드가 깨지 않는지 시험이 본다.
    pub(crate) static WAKEUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// 스레드 하나의 자리: 그 스레드가 쓸 Poll과 우편함의 받는 쪽 끝.
pub(crate) struct Seat<M> {
    poll: Poll,
    inbox: Receiver<Mail<M>>,
}

/// 스레드 하나의 자리와, 다른 스레드가 그 스레드에 우편을 넣고 깨우는 데 쓰는 창구를 만든다.
/// Poll 하나에 깨우개는 하나만 둘 수 있다.
pub(crate) fn seat<M>() -> io::Result<(Seat<M>, Remote<M>)> {
    let poll = Poll::new()?;
    let waker = Waker::new(poll.registry(), WAKER)?;
    let (sender, inbox) = mpsc::channel();
    Ok((Seat { poll, inbox }, Remote { sender, waker }))
}

pub(crate) struct Driver<M> {
    poll: Poll,
    events: Events,
    sources: Sources,
    timers: Timers,
    // 이 스레드에 놓인 듣기 소켓.
    listeners: Vec<Listener>,
    inbox: Receiver<Mail<M>>,
    handle: Handle<M>,
    thread: usize,
    turn_budget: usize,
}

impl<M> Driver<M> {
    pub(crate) fn new(
        seat: Seat<M>,
        handle: Handle<M>,
        thread: usize,
        event_capacity: usize,
        turn_budget: usize,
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
        }
    }

    /// 듣기 소켓을 이 스레드의 Poll에 등록한다.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let id = self
            .sources
            .insert(Kind::Listener(self.listeners.len()), listener.raw_fd())
            .expect("a new listening socket has an fd of its own");
        listener.register(self.poll.registry(), id)?;
        self.listeners.push(listener);
        Ok(())
    }

    /// 이 스레드의 핸들러를 만들고, 런타임이 멈출 때까지 루프를 돈다. 돌아갈 때 핸들러가 먼저 버려지고
    /// 그 뒤에 Poll이 닫힌다.
    pub(crate) fn run<H, F>(self, factory: F) -> io::Result<()>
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
        } = self;
        let mut handler = factory(&mut Context {
            registry: poll.registry(),
            sources: &mut sources,
            timers: &mut timers,
            handle: &handle,
            thread,
            turn_budget,
        });
        // 우편함에 아직 꺼내지 않은 우편이 있을 수 있는가.
        let mut mail_pending = false;
        loop {
            let busy = sources.queued_turns() > 0 || mail_pending;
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
                turn_budget,
            };

            // 기한이 된 타이머를 기한 순으로 울린다. 울리는 동안 걸리거나 옮겨진 타이머는 기한이 이미
            // 지났더라도 다음 바퀴에 울린다. 그래서 타이머가 타이머를 거듭 걸어도 다른 일이 굶지 않는다.
            if cx.timers.next_deadline().is_some() {
                cx.timers.collect_due(Instant::now());
                while let Some((timer, owner)) = cx.timers.next_due() {
                    match owner {
                        Owner::Handler(data) => handler.timer(&mut cx, timer, data),
                        // 아래의 차례 돌리기에서 이번 바퀴에 돈다.
                        Owner::Turn(id) => cx.sources.request_turn(id),
                    }
                }
            }

            for event in events.iter() {
                if event.token() == WAKER {
                    mail_pending = true;
                    continue;
                }
                let id = Id::from_token(event.token());
                match cx.sources.get(id) {
                    Some(Kind::Source) => handler.ready(&mut cx, id, Ready::from_event(event)),
                    Some(Kind::Listener(at)) => listeners[at].turn(id, &mut handler, &mut cx),
                    // 같은 묶음의 앞선 소식을 처리하다가 등록이 풀린 소스의 소식이다.
                    None => {}
                }
            }

            if mail_pending {
                mail_pending = open_mail(&inbox, &mut handler, &mut cx);
            }

            // 지금 큐에 있는 만큼만 돌린다. 도는 동안 청해진 차례는 다음 바퀴의 몫이다.
            for _ in 0..cx.sources.queued_turns() {
                match cx.sources.next_turn() {
                    Some((id, Kind::Source)) => handler.turn(&mut cx, id),
                    Some((id, Kind::Listener(at))) => listeners[at].turn(id, &mut handler, &mut cx),
                    // 차례를 청한 뒤에 등록이 풀렸다.
                    None => {}
                }
            }
        }
    }
}

/// Poll에서 기다릴 시간. 차례나 우편이 남아 있으면(`busy`) 기다리지 않고 살펴보기만 한다. 없으면 가장
/// 가까운 타이머 기한까지 기다리고, 타이머도 없으면 소식이 올 때까지 기한 없이 잔다(`None`).
fn poll_timeout(busy: bool, next_deadline: Option<Instant>) -> Option<Duration> {
    if busy {
        return Some(Duration::ZERO);
    }
    next_deadline.map(|deadline| wait_until(deadline, Instant::now()))
}

/// 지금이 `now`일 때 `deadline`까지 Poll에서 기다릴 시간.
///
/// 남은 시간은 올리거나 깎지 않고 그대로 넘긴다. 이미 지난 기한은 0이 된다. `mio`는 epoll에서 이 값을
/// 밀리초로 올림하고(0은 0 그대로다), kqueue에서는 나노초까지 그대로 넘긴다. 그래서 1밀리초가 안 되는
/// 나머지가 0으로 깎여 기한까지 헛도는 일이 없다. epoll에서는 올림한 만큼(1밀리초 미만) 늦게 깬다.
/// 일찍 깨더라도 타이머는 지금 시각이 기한 이상일 때만 울리므로(`Timers::collect_due`) 기한 전에
/// 울리지 않는다.
///
/// 다만 [`MAX_POLL_WAIT`]보다 오래 기다리지는 않는다. 그 뒤에 깨어 기한이 아직 멀면 다시 잔다.
fn wait_until(deadline: Instant, now: Instant) -> Duration {
    deadline.saturating_duration_since(now).min(MAX_POLL_WAIT)
}

/// Poll에서 이벤트 묶음을 받는다.
fn wait(poll: &mut Poll, events: &mut Events, timeout: Option<Duration>) -> io::Result<()> {
    after_poll(poll.poll(events, timeout))
}

/// poll의 결과를 한 바퀴의 결과로 바꾼다. 신호로 끊긴 것(EINTR)은 오류가 아니라 소식 없이 깬 것으로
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

/// 우편함에서 상한까지 꺼내 핸들러에 준다. 상한을 채워 우편이 남아 있을 수 있으면 `true`를 돌려준다.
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
            }) => net::deliver(handler, cx, listener, stream, peer),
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
        // 신호로 끊긴 poll은 소식 없이 깬 것이다. 루프가 타이머를 살피고 제한 시간을 다시 잰다.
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
        // 보내면, 메시지는 돌던 바퀴가 가져가고 깨우기는 다음 바퀴를 한 번 헛돌게 해서 수가 어긋난다.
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
