//! poll 길의 기다리기: 스레드 하나의 자리(Poll, waker, 메시지 큐)와 Poll에서 기다릴 시간.

use crate::handle::{Mail, Remote, Wake};
use crate::timers;
use mio::{Events, Poll, Token, Waker};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

// waker의 토큰. `usize::MAX`라서 소켓 번호(자리 번호 부분이 `u32::MAX`인 번호는 쓰지 않는다,
// `slab::Slab::insert`)와도, 리슨 소켓의 토큰(`run::listener_token`)과도 겹치지 않는다.
pub(crate) const WAKER: Token = Token(usize::MAX);

// 한 주기에 메시지 큐에서 꺼내는 메시지 수의 상한. 메시지가 몰려와도 같은 스레드의 다른 일이 밀리지 않게 한다.
pub(crate) const INBOX_BATCH: usize = 256;

// Poll에서 한 번에 기다리는 시간의 상한(약 11.6일). macOS의 kevent는 기다릴 시간이 너무 길면 EINVAL을
// 돌려준다. Go 런타임이 kqueue에서 같은 이유로 같은 값(1e6초)에서 자른다(runtime/netpoll_kqueue.go).
// 가장 가까운 기한이 이보다 먼 스레드는 이 간격마다 한 번 깨어, 울릴 것이 없음을 보고 다시 잔다. Windows도
// 이 값으로 충분하다. `mio`는 IOCP에 기다릴 시간을 밀리초(u32)로 넘기고 `u32::MAX`밀리초(약 49.7일)에서
// 자르는데, 그 값은 Windows에서 "기한 없이"(INFINITE)라는 뜻이다. 이 상한(10억 밀리초)은 그보다 작다.
const MAX_POLL_WAIT: Duration = Duration::from_secs(1_000_000);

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

/// Poll에서 기다릴 시간. 할 일이 남아 있으면(`busy`) 기다리지 않고 살펴보기만 한다. 없으면 가장
/// 가까운 타이머 기한까지 기다리고, 타이머도 없으면 이벤트가 올 때까지 기한 없이 잔다(`None`).
pub(crate) fn poll_timeout(busy: bool, next_deadline: Option<Instant>) -> Option<Duration> {
    if busy {
        return Some(Duration::ZERO);
    }
    next_deadline.map(|deadline| wait_until(deadline, timers::now()))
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

#[cfg(test)]
mod tests {
    use super::{after_poll, poll_timeout, wait_until, MAX_POLL_WAIT};
    use std::io::{self, ErrorKind};
    use std::time::{Duration, Instant};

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
}
