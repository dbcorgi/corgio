//! 시간: [`sleep`], [`sleep_until`], [`timeout`], [`interval`].
//!
//! 타이머는 `corgio`의 스레드별 타이머([`Context::set_timer`](crate::Context::set_timer))에 건다. 그래서 건 스레드에서만
//! 울리고, 기한 전에는 울리지 않으며, 일이 없는 스레드는 가장 가까운 기한까지 잔다.

use crate::rt::executor::{self, Op};
use crate::rt::slab::Key;
use crate::rt::task::park;
use crate::TimerId;
use std::cell::Cell;
use std::error::Error;
use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{ready, Context, Poll, Waker};
use std::time::{Duration, Instant};

/// [`Sleep`] 하나와 실행기가 함께 쓰는 타이머의 상태.
pub(crate) struct Timer {
    fired: Cell<bool>,
    waiter: Cell<Option<Waker>>,
    // 실행기의 타이머 표에서의 번호와 `corgio`가 준 타이머 번호. 걸려 있는 동안에만 있다.
    armed: Cell<Option<(Key, TimerId)>>,
}

impl Timer {
    /// 실행기가 `corgio`에 타이머를 걸었다.
    pub(crate) fn arm(&self, key: Key, id: TimerId) {
        self.armed.set(Some((key, id)));
    }

    /// 걸려 있던 번호를 내준다. 취소할 때 쓴다.
    pub(crate) fn disarm(&self) -> Option<(Key, TimerId)> {
        self.armed.take()
    }

    /// 타이머가 울렸다. 기다리던 태스크를 깨운다.
    pub(crate) fn fire(&self) {
        self.armed.set(None);
        self.fired.set(true);
        if let Some(waiter) = self.waiter.take() {
            waiter.wake();
        }
    }
}

/// [`sleep`]과 [`sleep_until`]이 돌려주는 future. 기한이 되면 끝난다.
///
/// 타이머는 처음 poll할 때 건다. 끝나기 전에 버리면 타이머를 취소한다.
#[must_use = "futures do nothing unless awaited"]
pub struct Sleep {
    // 나타낼 수 없을 만큼 먼 기한이면 `None`이고, 끝나지 않는다.
    deadline: Option<Instant>,
    timer: Option<Rc<Timer>>,
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(timer) = &self.timer {
            if timer.fired.get() {
                return Poll::Ready(());
            }
            park(&timer.waiter, cx.waker());
            return Poll::Pending;
        }
        let Some(deadline) = self.deadline else {
            return Poll::Pending;
        };
        // 이미 지난 기한에는 타이머를 걸지 않는다.
        if deadline <= Instant::now() {
            return Poll::Ready(());
        }
        let timer = Rc::new(Timer {
            fired: Cell::new(false),
            waiter: Cell::new(Some(cx.waker().clone())),
            armed: Cell::new(None),
        });
        executor::current().defer(Op::SetTimer(Rc::clone(&timer), deadline));
        self.timer = Some(timer);
        Poll::Pending
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        let Some(timer) = self.timer.take() else {
            return;
        };
        if timer.fired.get() {
            return;
        }
        // 실행기가 이미 끝났으면 타이머도 함께 사라졌다.
        if let Some(shared) = executor::try_current() {
            shared.defer(Op::CancelTimer(timer));
        }
    }
}

impl fmt::Debug for Sleep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep")
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

/// `duration`이 지나면 끝나는 future를 만든다. 기한은 이 함수를 부른 때부터 잰다.
///
/// 기한 전에는 끝나지 않는다. 얼마나 늦게 끝나는지는 약속하지 않는다
/// ([`Context::set_timer`](crate::Context::set_timer)). 지금 시각에 `duration`을 더한 값을 나타낼 수 없으면
/// (`Duration::MAX` 등) 끝나지 않는 future가 된다.
///
/// `duration`이 0이어도 다른 태스크에 차례를 넘기지 않는다. 이미 지난 기한의 future는 처음 poll에서
/// 바로 끝난다.
pub fn sleep(duration: Duration) -> Sleep {
    Sleep {
        deadline: Instant::now().checked_add(duration),
        timer: None,
    }
}

/// `deadline`이 되면 끝나는 future를 만든다. 그 밖에는 [`sleep`]과 같다.
pub fn sleep_until(deadline: Instant) -> Sleep {
    Sleep {
        deadline: Some(deadline),
        timer: None,
    }
}

/// 일정한 주기로 울리는 타이머. [`interval`]로 만들고 [`tick`](Interval::tick)으로 기다린다.
///
/// 첫 기한은 만든 때이고, 그 뒤의 기한은 주기만큼씩 늘어난다. 기한에 늦게 기다리면(태스크가 다른 일을
/// 하느라 늦었으면) 지난 기한 하나에 바로 울리고, 그사이 놓친 기한들은 건너뛴다: 다음 기한은 방금 울린
/// 기한에 주기의 정수 배를 더한 시각 가운데 지금보다 뒤인 가장 이른 것이다. 그래서 늦어진 만큼 몰아서
/// 울리지 않고, 기한은 처음 기한에서 주기의 정수 배 자리를 지킨다.
///
/// 늦은 `tick`(첫 `tick`이 아니고, 기다리기 시작할 때 기한이 이미 지났다)은 끝나기 전에 같은 스레드의
/// 다른 태스크에 차례를 한 번 넘긴다. 그래서 한 번 도는 데 주기보다 오래 걸리는 루프도 스레드를
/// 독차지하지 않는다.
///
/// ```
/// use corgio::Builder;
/// use corgio::rt::interval;
/// use std::time::Duration;
///
/// # fn main() -> std::io::Result<()> {
/// let (done, finished) = std::sync::mpsc::channel();
/// let runtime = corgio::rt::start(Builder::new().threads(1), move |_thread| {
///     let done = done.clone();
///     async move {
///         let mut ticks = interval(Duration::from_millis(10));
///         let first = ticks.tick().await;
///         let second = ticks.tick().await;
///         // 기한은 처음 기한에서 주기의 정수 배 자리에 있다. 늦었다면 놓친 기한을 건너뛴다.
///         assert!(second > first);
///         assert_eq!((second - first).as_nanos() % Duration::from_millis(10).as_nanos(), 0);
///         done.send(()).unwrap();
///     }
/// })?;
/// finished.recv().unwrap();
/// runtime.stop();
/// runtime.join()
/// # }
/// ```
#[derive(Debug)]
pub struct Interval {
    period: Duration,
    // 다음 기한. 나타낼 수 없을 만큼 멀어지면 `None`이고, 더 울리지 않는다.
    next: Option<Instant>,
    // 첫 `tick`이 끝났다.
    ticked: bool,
}

impl Interval {
    /// 다음 기한이 되면 그 기한을 낸다. 첫 `tick`은 바로 끝난다.
    ///
    /// 낸 값은 울린 시각이 아니라 기한이다. 기한 전에는 끝나지 않고, 얼마나 늦게 끝나는지는
    /// [`sleep`]과 같이 약속하지 않는다.
    ///
    /// 취소에 안전하다. 끝나기 전에 버려진 future는 기한을 넘기지 않으므로, 다음 `tick`이 같은 기한을
    /// 기다린다.
    pub fn tick(&mut self) -> impl Future<Output = Instant> + '_ {
        let mut sleep = Sleep {
            deadline: self.next,
            timer: None,
        };
        let mut first_poll = true;
        poll_fn(move |cx| {
            if first_poll {
                first_poll = false;
                // 늦은 tick은 다른 태스크에 차례를 한 번 넘긴다. 기한은 아직 넘기지 않으므로 이 사이에
                // 버려져도 다음 `tick`이 같은 기한을 낸다.
                let late = self.ticked && self.next.is_some_and(|next| next <= Instant::now());
                if late {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
            }
            ready!(Pin::new(&mut sleep).poll(cx));
            // 끝났다면 기한이 있었다.
            let fired = self.next.expect("a finished sleep has a deadline");
            self.next = next_deadline(fired, self.period, Instant::now());
            self.ticked = true;
            Poll::Ready(fired)
        })
    }

    /// 주기.
    pub fn period(&self) -> Duration {
        self.period
    }
}

// `fired`에 `period`의 정수 배를 더한 시각 가운데 `now`보다 뒤인 가장 이른 것. 나타낼 수 없으면 `None`.
fn next_deadline(fired: Instant, period: Duration, now: Instant) -> Option<Instant> {
    let late = now.saturating_duration_since(fired).as_nanos();
    let periods = late / period.as_nanos() + 1;
    let ahead = u64::try_from(periods * period.as_nanos()).ok()?;
    fired.checked_add(Duration::from_nanos(ahead))
}

/// `period`마다 울리는 [`Interval`]을 만든다. 첫 기한은 지금이라 첫 [`tick`](Interval::tick)은 바로
/// 끝난다. 놓친 기한을 어떻게 다루는지는 [`Interval`]에 적혀 있다.
///
/// # Panics
///
/// `period`가 0이면 패닉한다.
pub fn interval(period: Duration) -> Interval {
    assert!(!period.is_zero(), "the interval period must not be zero");
    Interval {
        period,
        next: Some(Instant::now()),
        ticked: false,
    }
}

/// [`timeout`]에 준 시간이 다 지나도록 future가 끝나지 않았다.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl Error for Elapsed {}

/// [`timeout`]이 돌려주는 future. 감싼 future가 기한 안에 끝나면 그 값을 `Ok`로, 끝나지 않으면
/// [`Elapsed`]를 낸다.
#[must_use = "futures do nothing unless awaited"]
pub struct Timeout<F> {
    // 이 크레이트에는 unsafe 코드가 없어서, 자리를 옮기면 안 되는 future를 힙에 고정해 둔다.
    future: Pin<Box<F>>,
    sleep: Sleep,
}

impl<F: Future> Future for Timeout<F> {
    type Output = Result<F::Output, Elapsed>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if let Poll::Ready(value) = this.future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        Pin::new(&mut this.sleep).poll(cx).map(|()| Err(Elapsed))
    }
}

impl<F> fmt::Debug for Timeout<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout")
            .field("sleep", &self.sleep)
            .finish_non_exhaustive()
    }
}

/// `future`를 `duration` 안에 끝내게 한다. 그 안에 끝나면 그 값을 `Ok`로, 끝나지 않으면
/// [`Elapsed`]를 돌려주고 `future`를 버린다. 기한은 [`sleep`]과 마찬가지로 이 함수를 부른 때부터 잰다.
///
/// `future`를 먼저 poll하므로, 기한이 지난 뒤에 poll되더라도 그때 끝난 `future`의 값은 잃지 않는다.
/// `future`가 처음 poll에서 끝나면 타이머는 걸리지 않는다.
///
/// `future`는 힙에 둔다(부를 때마다 할당 한 번).
///
/// 버려진 `future`가 하던 일이 어디까지 됐는지는 그 future에 달렸다(취소 안전성). 이 크레이트의
/// 연산별 취소 안전성은 [`TcpStream`](crate::rt::TcpStream)에 적혀 있다.
pub fn timeout<F: Future>(duration: Duration, future: F) -> Timeout<F> {
    Timeout {
        future: Box::pin(future),
        sleep: sleep(duration),
    }
}
