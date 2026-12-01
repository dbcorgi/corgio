//! 타이머: 기한 전에는 울리지 않고, 많아야 한 번 울리고, 취소하면 울리지 않고, 옮기면 새 기한에 울린다.
//!
//! 일이 없는 스레드가 타이머 때문에 헛돌거나 주기적으로 깨지 않는다는 것은 루프가 깬 횟수를 세어야 볼
//! 수 있어서, 라이브러리 안의 단위 시험(`driver::tests`)이 본다.

use dbcorgi_pool::mio::net::UdpSocket;
use dbcorgi_pool::mio::Interest;
use dbcorgi_pool::{Builder, Context, Handler, Id, Ready, Runtime, TimerId};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

// 기다림의 제한 시간. 넘기면 시험이 멈춰 서지 않고 실패한다.
const TIMEOUT: Duration = Duration::from_secs(10);
// 타이머가 기한보다 늦어도 되는 폭. 느린 CI를 감안해 넉넉히 잡는다.
const LATE: Duration = Duration::from_secs(2);

// 스레드에서 돌릴 일. 시험이 메시지로 보낸다.
struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Probe, &mut Context<'_, Job>) + Send;
type TimerHook = Box<dyn FnMut(&mut Context<'_, Job>, TimerId)>;
type TurnHook = Box<dyn FnMut(&mut Context<'_, Job>, Id)>;

// 울린 타이머를 시험에 알리는 핸들러. 타이머가 울릴 때와 차례가 올 때 할 일은 시험이 정한다.
struct Probe {
    // 울린 타이머의 번호, 걸 때 준 값, 울린 시각.
    fired: mpsc::Sender<(TimerId, usize, Instant)>,
    on_timer: Option<TimerHook>,
    on_turn: Option<TurnHook>,
    // 차례를 청할 소스가 필요한 시험이 등록해 두는 소켓.
    socket: Option<UdpSocket>,
}

impl Handler for Probe {
    type Message = Job;

    fn ready(&mut self, _cx: &mut Context<'_, Job>, _id: Id, _ready: Ready) {}

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, cx: &mut Context<'_, Job>, timer: TimerId, data: usize) {
        self.fired.send((timer, data, Instant::now())).unwrap();
        if let Some(hook) = self.on_timer.as_mut() {
            hook(cx, timer);
        }
    }

    fn turn(&mut self, cx: &mut Context<'_, Job>, id: Id) {
        if let Some(hook) = self.on_turn.as_mut() {
            hook(cx, id);
        }
    }
}

struct Fixture {
    runtime: Runtime<Job>,
    fired: mpsc::Receiver<(TimerId, usize, Instant)>,
}

fn start() -> Fixture {
    let (fired, fires) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Probe {
            fired: fired.clone(),
            on_timer: None,
            on_turn: None,
            socket: None,
        })
        .unwrap();
    Fixture {
        runtime,
        fired: fires,
    }
}

impl Fixture {
    // 스레드의 핸들러 안에서 `job`을 돌리고 그 결과를 받는다.
    fn run<T, F>(&self, job: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(&mut Probe, &mut Context<'_, Job>) -> T + Send + 'static,
    {
        let (result, results) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| {
            result.send(job(probe, cx)).unwrap();
        }));
        self.runtime.handle().send(0, job).unwrap();
        results.recv_timeout(TIMEOUT).unwrap()
    }

    // 다음에 울린 타이머. `deadline`보다 이르지 않고 너무 늦지 않았는지도 본다. 걸 때 준 값을 돌려준다.
    fn expect_fire(&self, timer: TimerId, deadline: Instant) -> usize {
        let (fired, data, at) = self.fired.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(fired, timer);
        assert!(at >= deadline, "fired {:?} early", deadline - at);
        assert!(at - deadline < LATE, "fired {:?} late", at - deadline);
        data
    }

    // 이 시간 동안 아무 타이머도 울리지 않아야 한다.
    fn expect_silence(&self, duration: Duration) {
        if let Ok((timer, ..)) = self.fired.recv_timeout(duration) {
            panic!("{timer:?} fired unexpectedly");
        }
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }
}

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

#[test]
fn fires_once_and_not_before_its_deadline() {
    let fixture = start();
    let (timer, deadline) = fixture.run(|_, cx| {
        let deadline = Instant::now() + ms(100);
        (cx.set_timer(deadline, 0), deadline)
    });
    fixture.expect_fire(timer, deadline);

    // 지금부터 얼마 뒤로 거는 쪽도 같다.
    let (timer, earliest) = fixture.run(|_, cx| {
        let before = Instant::now();
        (cx.set_timer_after(ms(50), 0), before + ms(50))
    });
    fixture.expect_fire(timer, earliest);

    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn cancelled_timer_does_not_fire() {
    let fixture = start();
    let (kept, deadline, cancels) = fixture.run(|_, cx| {
        let cancelled = cx.set_timer_after(ms(100), 0);
        let deadline = Instant::now() + ms(200);
        let kept = cx.set_timer(deadline, 0);
        let cancels = [cx.cancel_timer(cancelled), cx.cancel_timer(cancelled)];
        (kept, deadline, cancels)
    });
    // 처음 취소만 통한다.
    assert_eq!(cancels, [true, false]);

    fixture.expect_fire(kept, deadline);
    fixture.expect_silence(ms(300));
    fixture.stop();
}

#[test]
fn moved_timer_fires_at_its_new_deadline() {
    let fixture = start();
    let (base, later, earlier, reference, moved) = fixture.run(|_, cx| {
        let base = Instant::now();
        let later = cx.set_timer(base + ms(50), 0);
        let earlier = cx.set_timer(base + ms(10_000), 0);
        let reference = cx.set_timer(base + ms(150), 0);
        let moved = [
            cx.reset_timer(later, base + ms(300)),
            cx.reset_timer(earlier, base + ms(50)),
        ];
        (base, later, earlier, reference, moved)
    });
    assert_eq!(moved, [true, true]);

    // 번호는 그대로이고, 옮긴 기한의 순서대로 울린다.
    fixture.expect_fire(earlier, base + ms(50));
    fixture.expect_fire(reference, base + ms(150));
    fixture.expect_fire(later, base + ms(300));
    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn many_timers_fire_in_deadline_order_exactly_once() {
    const COUNT: usize = 10_000;
    const STEP: Duration = Duration::from_micros(20);

    let fixture = start();
    // 기한이 k번째로 이른 타이머가 timers[k]이고, 그 타이머에는 값 k를 싣는다. 거는 순서는 뒤섞는다.
    let (base, timers) = fixture.run(|_, cx| {
        let mut order: Vec<usize> = (0..COUNT).collect();
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for i in (1..COUNT).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            order.swap(i, state as usize % (i + 1));
        }
        let base = Instant::now() + ms(50);
        let mut timers = vec![None; COUNT];
        for rank in order {
            timers[rank] = Some(cx.set_timer(base + STEP * rank as u32, rank));
        }
        (base, timers)
    });

    for (rank, timer) in timers.into_iter().enumerate() {
        let data = fixture.expect_fire(timer.unwrap(), base + STEP * rank as u32);
        assert_eq!(data, rank);
    }
    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn timer_set_inside_a_timer_callback_is_honoured() {
    let fixture = start();
    let (chained, chain) = mpsc::channel();
    let (first, deadline) = fixture.run(move |probe, cx| {
        // 울릴 때마다 다음 타이머를 건다. 번갈아 가며 이미 지난 기한과 조금 뒤의 기한으로 건다.
        let mut remaining = 6;
        probe.on_timer = Some(Box::new(move |cx, _timer| {
            if remaining == 0 {
                return;
            }
            remaining -= 1;
            let delay = if remaining % 2 == 0 { ms(0) } else { ms(5) };
            let deadline = Instant::now() + delay;
            chained.send((cx.set_timer(deadline, 0), deadline)).unwrap();
        }));
        let deadline = Instant::now() + ms(10);
        (cx.set_timer(deadline, 0), deadline)
    });

    fixture.expect_fire(first, deadline);
    for _ in 0..6 {
        let (timer, deadline) = chain.recv_timeout(TIMEOUT).unwrap();
        fixture.expect_fire(timer, deadline);
    }
    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn cancel_and_move_inside_a_timer_callback_reach_timers_due_in_the_same_round() {
    let fixture = start();
    let (outcome, outcomes) = mpsc::channel();
    let (first, moved, base) = fixture.run(move |probe, cx| {
        // 셋의 기한이 거의 같아, 스레드가 깼을 때 셋 다 기한이 되어 있다.
        let base = Instant::now() + ms(30);
        let first = cx.set_timer(base, 0);
        let cancelled = cx.set_timer(base + Duration::from_nanos(1), 0);
        let moved = cx.set_timer(base + Duration::from_nanos(2), 0);
        probe.on_timer = Some(Box::new(move |cx, timer| {
            if timer == first {
                let deadline = Instant::now() + ms(200);
                let done = (cx.cancel_timer(cancelled), cx.reset_timer(moved, deadline));
                outcome.send((done, deadline)).unwrap();
            }
        }));
        (first, moved, base)
    });

    fixture.expect_fire(first, base);
    let (done, deadline) = outcomes.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(done, (true, true));
    // 취소한 것은 울리지 않고, 옮긴 것은 이번이 아니라 새 기한에 울린다.
    fixture.expect_fire(moved, deadline);
    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn thread_saturated_by_requested_turns_still_fires_timers() {
    let fixture = start();
    let turns = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&turns);
    let (armed, arms) = mpsc::channel();
    fixture.run(move |probe, cx| {
        let mut socket = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let id = cx.register(&mut socket, Interest::READABLE).unwrap();
        probe.socket = Some(socket);
        // 차례가 올 때마다 다시 청한다. 이 스레드는 이제 Poll에서 자지 않고 계속 돈다.
        // 타이머는 첫 차례 안에서 건다.
        probe.on_turn = Some(Box::new(move |cx, id| {
            if counter.fetch_add(1, Relaxed) == 0 {
                let deadline = Instant::now() + ms(100);
                armed.send((cx.set_timer(deadline, 0), deadline)).unwrap();
            }
            cx.request_turn(id);
        }));
        cx.request_turn(id);
    });

    let (timer, deadline) = arms.recv_timeout(TIMEOUT).unwrap();
    fixture.expect_fire(timer, deadline);
    // 기한까지 스레드가 정말로 돌고 있었다.
    assert!(turns.load(Relaxed) > 100, "{} turns", turns.load(Relaxed));
    fixture.stop();
}

#[test]
fn stale_timer_id_is_rejected() {
    let fixture = start();

    // 취소한 뒤의 번호.
    let (stale, fresh, deadline, rejected) = fixture.run(|_, cx| {
        let stale = cx.set_timer_after(ms(3_600_000), 0);
        assert!(cx.cancel_timer(stale));
        let deadline = Instant::now() + ms(50);
        // 죽은 번호의 자리를 다시 쓰더라도 새 타이머의 번호는 다르다.
        let fresh = cx.set_timer(deadline, 0);
        let rejected = [
            cx.cancel_timer(stale),
            cx.reset_timer(stale, Instant::now()),
        ];
        (stale, fresh, deadline, rejected)
    });
    assert_ne!(stale, fresh);
    assert_eq!(rejected, [false, false]);
    // 죽은 번호로 한 일이 새 타이머를 건드리지 않았다.
    fixture.expect_fire(fresh, deadline);

    // 울린 뒤의 번호. 울리는 중(Handler::timer 안)에도 이미 죽어 있다.
    let (inside, insides) = mpsc::channel();
    let (fired, deadline) = fixture.run(move |probe, cx| {
        probe.on_timer = Some(Box::new(move |cx, timer| {
            let rejected = [
                cx.cancel_timer(timer),
                cx.reset_timer(timer, Instant::now()),
            ];
            inside.send(rejected).unwrap();
        }));
        let deadline = Instant::now() + ms(20);
        (cx.set_timer(deadline, 0), deadline)
    });
    fixture.expect_fire(fired, deadline);
    assert_eq!(insides.recv_timeout(TIMEOUT).unwrap(), [false, false]);
    let rejected = fixture.run(move |_, cx| {
        [
            cx.cancel_timer(fired),
            cx.reset_timer(fired, Instant::now()),
        ]
    });
    assert_eq!(rejected, [false, false]);
    // 죽은 번호를 옮기려던 것이 타이머를 다시 걸지 않았다.
    fixture.expect_silence(ms(200));
    fixture.stop();
}

#[test]
fn timer_carries_its_data_and_keeps_it_when_moved() {
    let fixture = start();
    let (base, plain, moved, relative) = fixture.run(|_, cx| {
        let base = Instant::now();
        let plain = cx.set_timer(base + ms(20), usize::MAX);
        let moved = cx.set_timer(base + ms(5_000), 41);
        assert!(cx.reset_timer(moved, base + ms(40)));
        let relative = cx.set_timer_after(ms(60), 0);
        (base, plain, moved, relative)
    });

    // 런타임은 값을 해석하지 않고 그대로 돌려준다. 옮겨도 값은 그대로다.
    assert_eq!(fixture.expect_fire(plain, base + ms(20)), usize::MAX);
    assert_eq!(fixture.expect_fire(moved, base + ms(40)), 41);
    assert_eq!(fixture.expect_fire(relative, base + ms(60)), 0);
    fixture.stop();
}

#[test]
fn far_future_timer_does_not_break_the_loop() {
    let fixture = start();
    // 10년 뒤의 타이머만 걸려 있으면 스레드는 그 기한까지 자려고 한다. 그만큼 긴 시간은 OS가 받지
    // 않을 수 있어(맥의 kevent는 EINVAL을 준다) 런타임이 한 번에 기다리는 시간을 자른다.
    let far = fixture.run(|_, cx| {
        let ten_years = Duration::from_secs(10 * 365 * 24 * 3600);
        cx.set_timer(Instant::now() + ten_years, 0)
    });
    // 스레드가 그 타이머만 가지고 잠들 시간을 준다.
    fixture.expect_silence(ms(200));

    // 스레드는 살아 있다. 메시지를 받고, 가까운 타이머를 제때 울리고, 먼 타이머를 취소할 수 있다.
    let (near, deadline) = fixture.run(|_, cx| {
        let deadline = Instant::now() + ms(50);
        (cx.set_timer(deadline, 0), deadline)
    });
    fixture.expect_fire(near, deadline);
    assert!(fixture.run(move |_, cx| cx.cancel_timer(far)));

    // 먼 타이머가 걸린 채로도 멈춘다.
    fixture.run(|_, cx| cx.set_timer_after(Duration::from_secs(10 * 365 * 24 * 3600), 0));
    fixture.expect_silence(ms(100));
    fixture.stop();
}

#[test]
fn delay_too_long_for_the_clock_gives_a_timer_that_never_fires() {
    let fixture = start();
    // 지금 시각에 더하면 Instant로 나타낼 수 없는 지연이다. 패닉하지 않고, 울리지 않는 타이머가 걸린다.
    let never = fixture.run(|_, cx| cx.set_timer_after(Duration::MAX, 9));
    fixture.expect_silence(ms(200));

    // 번호는 살아 있다. 기한을 주면 그때 울리고, 걸 때 준 값도 그대로다.
    let deadline = fixture.run(move |_, cx| {
        let deadline = Instant::now() + ms(30);
        assert!(cx.reset_timer(never, deadline));
        deadline
    });
    assert_eq!(fixture.expect_fire(never, deadline), 9);

    // 취소할 수도 있다.
    let cancelled = fixture.run(|_, cx| {
        let never = cx.set_timer_after(Duration::MAX, 0);
        [cx.cancel_timer(never), cx.cancel_timer(never)]
    });
    assert_eq!(cancelled, [true, false]);
    fixture.stop();
}
