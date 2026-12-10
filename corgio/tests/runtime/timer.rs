//! Timers: a timer does not fire before its deadline, fires at most once, does not fire when cancelled, and
//! fires at the new deadline when moved.
//!
//! That an idle thread does not spin or wake periodically because of timers can be seen only by counting the
//! loop's wakeups, so the unit tests inside the library (`poll::run::tests`) check it. Moved from the old
//! readiness-based test (`tests/timer.rs`).

use corgio::{Builder, Completion, Context, Handler, Runtime, Sock, TimerId};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};

// The time limit for waits. Past it, the test fails instead of hanging.
const TIMEOUT: Duration = Duration::from_secs(10);
// How late a timer may fire after its deadline. Generous, to allow for slow CI.
const LATE: Duration = Duration::from_secs(2);

// A job to run on the thread. The test sends it as a message.
struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Probe, &mut Context<'_, Job>) + Send;
type TimerHook = Box<dyn FnMut(&mut Context<'_, Job>, TimerId)>;
type TurnHook = Box<dyn FnMut(&mut Context<'_, Job>)>;

// A handler that reports fired timers to the test. The test decides what to do when a timer fires and when a
// round ends (`after_completions`).
struct Probe {
    // The fired timer's number, the value given when it was set, and the time it fired.
    fired: mpsc::Sender<(TimerId, usize, Instant)>,
    on_timer: Option<TimerHook>,
    on_turn: Option<TurnHook>,
}

impl Handler for Probe {
    type Message = Job;

    fn accepted(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, Job>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, cx: &mut Context<'_, Job>, timer: TimerId, data: usize) {
        self.fired.send((timer, data, Instant::now())).unwrap();
        if let Some(hook) = self.on_timer.as_mut() {
            hook(cx, timer);
        }
    }

    fn after_completions(&mut self, cx: &mut Context<'_, Job>) {
        if let Some(hook) = self.on_turn.as_mut() {
            hook(cx);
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
        })
        .unwrap();
    Fixture {
        runtime,
        fired: fires,
    }
}

impl Fixture {
    // Runs `job` inside the thread's handler and receives its result.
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

    // The next timer that fired. Also checks that it was not earlier than `deadline` and not too late. Returns
    // the value given when it was set.
    fn expect_fire(&self, timer: TimerId, deadline: Instant) -> usize {
        let (fired, data, at) = self.fired.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(fired, timer);
        assert!(at >= deadline, "fired {:?} early", deadline - at);
        assert!(at - deadline < LATE, "fired {:?} late", at - deadline);
        data
    }

    // No timer may fire during this time.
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

    // The numbers stay the same, and the timers fire in the order of their moved deadlines.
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
    // The timer with the kth earliest deadline is timers[k], and it carries the value k. The order of setting
    // them is shuffled.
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
        // Each time one fires, sets the next timer. It alternates between a deadline already past and one a
        // little later.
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
        // The three deadlines are nearly the same, so all three are due when the thread wakes.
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
    // The cancelled one does not fire, and the moved one fires at its new deadline, not now.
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
        // Requests a turn again each time the turn (`after_completions`) comes. This thread now keeps running
        // without sleeping in Poll. The timer is set inside the first turn.
        probe.on_turn = Some(Box::new(move |cx| {
            if counter.fetch_add(1, Relaxed) == 0 {
                let deadline = Instant::now() + ms(100);
                armed.send((cx.set_timer(deadline, 0), deadline)).unwrap();
            }
            cx.request_turn();
        }));
        cx.request_turn();
    });

    let (timer, deadline) = arms.recv_timeout(TIMEOUT).unwrap();
    fixture.expect_fire(timer, deadline);
    // The thread really was running until the deadline.
    assert!(turns.load(Relaxed) > 100, "{} turns", turns.load(Relaxed));
    fixture.stop();
}

#[test]
fn stale_timer_id_is_rejected() {
    let fixture = start();

    // A number after cancelling.
    let (stale, fresh, deadline, rejected) = fixture.run(|_, cx| {
        let stale = cx.set_timer_after(ms(3_600_000), 0);
        assert!(cx.cancel_timer(stale));
        let deadline = Instant::now() + ms(50);
        // Even if the dead number's slot is reused, the new timer's number is different.
        let fresh = cx.set_timer(deadline, 0);
        let rejected = [
            cx.cancel_timer(stale),
            cx.reset_timer(stale, Instant::now()),
        ];
        (stale, fresh, deadline, rejected)
    });
    assert_ne!(stale, fresh);
    assert_eq!(rejected, [false, false]);
    // What was done with the dead number did not touch the new timer.
    fixture.expect_fire(fresh, deadline);

    // A number after firing. It is already dead while firing (inside Handler::timer).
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
    // Trying to move the dead number did not set the timer again.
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

    // The runtime does not interpret the value and returns it as is. Moving keeps the value.
    assert_eq!(fixture.expect_fire(plain, base + ms(20)), usize::MAX);
    assert_eq!(fixture.expect_fire(moved, base + ms(40)), 41);
    assert_eq!(fixture.expect_fire(relative, base + ms(60)), 0);
    fixture.stop();
}

#[test]
fn far_future_timer_does_not_break_the_loop() {
    let fixture = start();
    // With only a timer 10 years away, the thread tries to sleep until that deadline. The OS may not accept such
    // a long time (kevent on macOS gives EINVAL), so the runtime caps how long it waits at once.
    let far = fixture.run(|_, cx| {
        let ten_years = Duration::from_secs(10 * 365 * 24 * 3600);
        cx.set_timer(Instant::now() + ten_years, 0)
    });
    // Gives the thread time to fall asleep with only that timer.
    fixture.expect_silence(ms(200));

    // The thread is alive. It receives messages, fires a near timer on time, and can cancel the far timer.
    let (near, deadline) = fixture.run(|_, cx| {
        let deadline = Instant::now() + ms(50);
        (cx.set_timer(deadline, 0), deadline)
    });
    fixture.expect_fire(near, deadline);
    assert!(fixture.run(move |_, cx| cx.cancel_timer(far)));

    // It stops even with the far timer still set.
    fixture.run(|_, cx| cx.set_timer_after(Duration::from_secs(10 * 365 * 24 * 3600), 0));
    fixture.expect_silence(ms(100));
    fixture.stop();
}

#[test]
fn delay_too_long_for_the_clock_gives_a_timer_that_never_fires() {
    let fixture = start();
    // A delay that cannot be represented as an Instant when added to now. It does not panic, and a timer that
    // never fires is set.
    let never = fixture.run(|_, cx| cx.set_timer_after(Duration::MAX, 9));
    fixture.expect_silence(ms(200));

    // The number is alive. Given a deadline, it fires then, with the value given when it was set.
    let deadline = fixture.run(move |_, cx| {
        let deadline = Instant::now() + ms(30);
        assert!(cx.reset_timer(never, deadline));
        deadline
    });
    assert_eq!(fixture.expect_fire(never, deadline), 9);

    // It can also be cancelled.
    let cancelled = fixture.run(|_, cx| {
        let never = cx.set_timer_after(Duration::MAX, 0);
        [cx.cancel_timer(never), cx.cancel_timer(never)]
    });
    assert_eq!(cancelled, [true, false]);
    fixture.stop();
}

/// The defect it catches: a burst of due timers all fires in one round (the thread does nothing else until the
/// last one), or the timers beyond a round's limit are lost or wait for something else to wake the thread.
#[test]
fn a_round_fires_at_most_256_timers_and_the_rest_fire_in_the_next_rounds() {
    const COUNT: usize = 600;

    let fixture = start();
    let (round, rounds) = mpsc::channel();
    let (base, timers) = fixture.run(move |probe, cx| {
        // Counts the timers fired in a round and reports the count when the round ends.
        let fired = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&fired);
        probe.on_timer = Some(Box::new(move |_cx, _timer| {
            counter.fetch_add(1, Relaxed);
        }));
        probe.on_turn = Some(Box::new(move |_cx| {
            let count = fired.swap(0, Relaxed);
            if count > 0 {
                round.send(count).unwrap();
            }
        }));
        // The deadlines are 1 nanosecond apart, so all of them are past when the next round starts.
        let base = Instant::now();
        let timers: Vec<TimerId> = (0..COUNT)
            .map(|rank| cx.set_timer(base + Duration::from_nanos(rank as u64), rank))
            .collect();
        (base, timers)
    });

    for (rank, timer) in timers.into_iter().enumerate() {
        let data = fixture.expect_fire(timer, base + Duration::from_nanos(rank as u64));
        assert_eq!(data, rank);
    }
    let per_round: Vec<usize> = (0..3)
        .map(|_| rounds.recv_timeout(TIMEOUT).unwrap())
        .collect();
    assert_eq!(per_round, [256, 256, 88]);
    fixture.expect_silence(ms(200));
    fixture.stop();
}

// Defects caught: `now` reading the clock again inside one round, or keeping one round's time into the next.
#[test]
fn now_is_one_reading_per_round() {
    let fixture = start();
    let (times, at) = mpsc::channel();
    let (first, second, deadline) = fixture.run(move |probe, cx| {
        probe.on_timer = Some(Box::new(move |cx, _timer| {
            times.send(cx.now()).unwrap();
        }));
        let first = cx.now();
        std::thread::sleep(ms(20));
        let second = cx.now();
        let deadline = first + ms(30);
        cx.set_timer(deadline, 0);
        (first, second, deadline)
    });
    assert_eq!(
        first, second,
        "a second call in the same round read the clock again"
    );
    // The timer fires in a later round, at or after its deadline.
    let later = at.recv_timeout(TIMEOUT).unwrap();
    assert!(later >= deadline, "a later round kept the old time");
    fixture.stop();
}
