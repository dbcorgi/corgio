//! Loop statistics (`Context::loop_stats`): rounds are always counted, time asleep follows the time the thread
//! waits in Poll, the longest round covers a slow callback and starts over when read, and nothing but rounds
//! advances while no timer is pending. These tests use no buffers, so the buffer pool never wants the clock.

use corgio::{Builder, Completion, Context, Handler, LoopStats, Runtime, Sock, TimerId};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(10);
// How long the idle and the busy thread are measured.
const WINDOW: Duration = Duration::from_millis(300);
// The period of the repeating timer.
const TICK: Duration = Duration::from_millis(2);

struct Job(Box<Work>);

type Work = dyn FnOnce(&mut Probe, &mut Context<'_, Job>) + Send;
type Hook = Box<dyn FnMut(&mut Context<'_, Job>)>;

// A handler whose timer, while `repeat` is on, sets itself again after `TICK`. `on_timer` and `on_turn` run in
// the timer and in `after_completions`.
struct Probe {
    repeat: bool,
    on_timer: Option<Hook>,
    on_turn: Option<Hook>,
}

impl Handler for Probe {
    type Message = Job;

    fn accepted(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, Job>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
        (job.0)(self, cx);
    }

    fn timer(&mut self, cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
        if self.repeat {
            cx.set_timer_after(TICK, 0);
        }
        if let Some(hook) = self.on_timer.as_mut() {
            hook(cx);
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
    // The statistics read in the handler's factory.
    first: LoopStats,
}

fn start() -> Fixture {
    let (first, firsts) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |cx| {
            first.send(cx.loop_stats()).unwrap();
            Probe {
                repeat: false,
                on_timer: None,
                on_turn: None,
            }
        })
        .unwrap();
    let first = firsts.recv_timeout(TIMEOUT).unwrap();
    Fixture { runtime, first }
}

impl Fixture {
    // Runs `job` on the thread and receives its result.
    fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> T + Send + 'static,
    ) -> T {
        let (result, results) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| {
            result.send(job(probe, cx)).unwrap()
        }));
        self.runtime.handle().send(0, job).unwrap();
        results.recv_timeout(TIMEOUT).unwrap()
    }

    // Starts the repeating timer.
    fn tick(&self) {
        self.run(|probe, cx| {
            probe.repeat = true;
            cx.set_timer_after(TICK, 0);
        });
    }

    fn stop(self) {
        self.runtime.stop();
        self.runtime.join().unwrap();
    }

    // The statistics read in `after_completions` of `count` rounds in a row: the round that runs a message, and
    // after it the rounds it asks for one by one.
    fn turns(&self, count: usize) -> Vec<LoopStats> {
        let (done, dones) = mpsc::channel();
        self.run(move |probe, _| {
            let mut read = Vec::new();
            probe.on_turn = Some(Box::new(move |cx| {
                if read.len() < count {
                    read.push(cx.loop_stats());
                    if read.len() < count {
                        cx.request_turn();
                    } else {
                        done.send(read.clone()).unwrap();
                    }
                }
            }));
        });
        dones.recv_timeout(TIMEOUT).unwrap()
    }
}

// Measured from the repeating timer over at least `WINDOW`: the wall time, and the differences of `asleep` and
// `rounds`.
struct Window {
    interval: Duration,
    asleep: Duration,
    rounds: u64,
}

// A timer hook that sends one `Window` once `WINDOW` has passed since its first call.
fn measure(done: Sender<Window>) -> Hook {
    let mut start: Option<(Instant, LoopStats)> = None;
    let mut done = Some(done);
    Box::new(move |cx| {
        let now = Instant::now();
        let stats = cx.loop_stats();
        let Some((at, first)) = start else {
            start = Some((now, stats));
            return;
        };
        if now - at >= WINDOW {
            if let Some(done) = done.take() {
                let window = Window {
                    interval: now - at,
                    asleep: stats.asleep - first.asleep,
                    rounds: stats.rounds - first.rounds,
                };
                done.send(window).unwrap();
            }
        }
    })
}

#[test]
fn rounds_grow_and_are_read_in_the_factory_messages_timers_and_turns() {
    let fixture = start();
    // In the handler's factory, before the first round.
    assert_eq!(fixture.first.rounds, 0);
    // In `after_completions` of rounds in a row: one more each round.
    let rounds: Vec<u64> = fixture.turns(4).iter().map(|stats| stats.rounds).collect();
    assert!(rounds[0] >= 1, "{rounds:?}");
    assert!(
        rounds.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "{rounds:?}"
    );

    // In a message, and in a timer set there, which fires in a later round.
    let (fired, fires) = mpsc::channel();
    let set = fixture.run(move |probe, cx| {
        probe.on_timer = Some(Box::new(move |cx| {
            fired.send(cx.loop_stats().rounds).unwrap()
        }));
        cx.set_timer_after(TICK, 0);
        cx.loop_stats().rounds
    });
    let fired = fires.recv_timeout(TIMEOUT).unwrap();
    assert!(set > rounds[3] && fired > set, "{rounds:?}, {set}, {fired}");
    fixture.stop();
}

#[test]
fn an_idle_thread_is_asleep_most_of_the_time_and_a_busy_one_is_not() {
    let fixture = start();
    let (done, windows) = mpsc::channel();
    fixture.run(move |probe, _| probe.on_timer = Some(measure(done)));
    fixture.tick();
    let idle = windows.recv_timeout(TIMEOUT).unwrap();
    assert!(
        idle.asleep >= idle.interval / 2,
        "idle: asleep {:?} of {:?}",
        idle.asleep,
        idle.interval
    );

    // Busy: every round asks for the next one, so the thread never waits in Poll.
    let (done, windows) = mpsc::channel();
    fixture.run(move |probe, cx| {
        probe.on_timer = Some(measure(done));
        probe.on_turn = Some(Box::new(|cx| cx.request_turn()));
        cx.request_turn();
    });
    let busy = windows.recv_timeout(TIMEOUT).unwrap();
    assert!(
        busy.asleep < busy.interval / 10,
        "busy: asleep {:?} of {:?}",
        busy.asleep,
        busy.interval
    );
    assert!(
        busy.rounds > idle.rounds,
        "busy {} rounds, idle {}",
        busy.rounds,
        idle.rounds
    );
    fixture.stop();
}

#[test]
fn longest_round_covers_a_slow_callback_and_starts_over_when_read() {
    // The work measured: one callback that takes this long.
    const WORK: Duration = Duration::from_millis(100);
    let fixture = start();
    let (read, reads) = mpsc::channel();
    fixture.run(move |probe, cx| {
        let mut slow = true;
        probe.repeat = true;
        probe.on_timer = Some(Box::new(move |cx| {
            if std::mem::take(&mut slow) {
                // A round that fires a timer read the clock, so the next round measures this one.
                cx.loop_stats();
                thread::sleep(WORK);
            } else {
                let _ = read.send((cx.loop_stats(), cx.loop_stats()));
            }
        }));
        cx.set_timer_after(TICK, 0);
    });
    let (after, again) = reads.recv_timeout(TIMEOUT).unwrap();
    assert!(after.longest_round >= WORK, "{:?}", after.longest_round);
    assert_eq!(again.longest_round, Duration::ZERO);
    let (next, _) = reads.recv_timeout(TIMEOUT).unwrap();
    assert!(next.longest_round < WORK, "{:?}", next.longest_round);
    fixture.stop();
}

#[test]
fn without_a_timer_only_rounds_grow() {
    let fixture = start();
    // Time passes between the rounds that run these messages.
    for _ in 0..3 {
        thread::sleep(Duration::from_millis(20));
        let stats = fixture.run(|_, cx| cx.loop_stats());
        assert_eq!(
            (stats.asleep, stats.longest_round),
            (Duration::ZERO, Duration::ZERO)
        );
    }
    let turns = fixture.turns(4);
    assert!(
        turns
            .windows(2)
            .all(|pair| pair[1].rounds == pair[0].rounds + 1),
        "{turns:?}"
    );
    for stats in turns {
        assert_eq!(
            (stats.asleep, stats.longest_round),
            (Duration::ZERO, Duration::ZERO)
        );
    }
    fixture.stop();
}

#[cfg(feature = "loop-profile")]
#[test]
fn a_profile_covers_finished_rounds_even_without_a_timer() {
    use crate::common::{Seen, Server};
    use std::io::{Read, Write};

    let server = Server::start(1);
    let (mut client, sock) = server.accept();
    let before = server.call(0, move |t, cx| {
        let snapshot = cx.loop_profile();
        t.react = Some(Box::new(move |cx, token, data| {
            assert_eq!((token, data), (1, true));
            cx.send_static(sock, b"y", 2);
        }));
        assert_eq!(snapshot, cx.loop_profile());
        snapshot
    });
    // Accumulate the short intervals between callbacks rather than relying on one queue pop
    // to span a clock tick.
    for _ in 0..64 {
        server.post(0, move |_, cx| cx.recv(sock, 1));
        client.write_all(b"x").unwrap();
        assert!(matches!(server.next(), Seen::Recv(1, Ok(Some(_)), false)));
        assert!(matches!(server.next(), Seen::Sent(2, Ok(1))));
        let mut reply = [0];
        client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"y");
    }
    server.call(0, move |_, cx| {
        let p = cx.loop_profile();
        let stats = cx.loop_stats();
        assert_eq!(cx.loop_profile(), p);
        assert_eq!(p.rounds + 1, stats.rounds);
        assert_eq!(stats.asleep, Duration::ZERO);
        assert!(p.reads > before.reads && p.writes > before.writes);
        assert!(p.handlers > before.handlers && p.completions > before.completions);
        assert_eq!(p.timers, Duration::ZERO);
        assert_eq!(p.reclamation, Duration::ZERO);
        assert_eq!(
            p.work,
            p.reads + p.writes + p.handlers + p.completions + p.other
        );
    });
}

#[cfg(feature = "loop-profile")]
#[test]
fn a_slow_timer_callback_counts_as_handler_work() {
    const TIMERS: usize = 128;
    let fixture = start();
    let (done, result) = mpsc::channel();
    fixture.run(move |probe, cx| {
        let before = cx.loop_profile();
        let mut fired = 0;
        let mut elapsed = Duration::ZERO;
        probe.on_timer = Some(Box::new(move |_| {
            fired += 1;
            if fired == 1 {
                let started = Instant::now();
                thread::sleep(TICK);
                elapsed = started.elapsed();
            }
            if fired == TIMERS {
                done.send((before, elapsed)).unwrap();
            }
        }));
        let deadline = cx.now() + TICK;
        for i in 0..TIMERS {
            cx.set_timer(deadline, i);
        }
    });
    let (before, elapsed) = result.recv_timeout(TIMEOUT).unwrap();
    let after = fixture.run(|_, cx| cx.loop_profile());
    assert!(after.handlers - before.handlers >= elapsed);
    assert!(after.timers > before.timers);
    assert_eq!(
        after.work,
        after.reads + after.completions + after.handlers + after.timers + after.other
    );
    fixture.stop();
}

#[test]
fn rounds_without_the_clock_leave_no_gap_in_longest_round() {
    const GAP: Duration = Duration::from_millis(100);
    let fixture = start();
    // One timer makes a round read the clock; after it the thread has no timer and reads no clock.
    let (fired, fires): (Sender<()>, Receiver<()>) = mpsc::channel();
    fixture.run(move |probe, cx| {
        probe.on_timer = Some(Box::new(move |_| fired.send(()).unwrap()));
        cx.set_timer_after(TICK, 0);
    });
    fires.recv_timeout(TIMEOUT).unwrap();
    for _ in 0..2 {
        thread::sleep(GAP);
        fixture.run(|_, _| ());
    }
    // Rounds with the clock again (10 firings of the repeating timer): none of them took the gaps above.
    let (done, dones) = mpsc::channel();
    fixture.run(move |probe, cx| {
        let mut fired = 0;
        probe.on_timer = Some(Box::new(move |_| {
            fired += 1;
            if fired == 10 {
                done.send(()).unwrap();
            }
        }));
        probe.repeat = true;
        cx.set_timer_after(TICK, 0);
        cx.loop_stats();
    });
    dones.recv_timeout(TIMEOUT).unwrap();
    let stats = fixture.run(|_, cx| cx.loop_stats());
    assert!(stats.longest_round < GAP / 2, "{:?}", stats.longest_round);
    fixture.stop();
}
