//! Messages: from outside the runtime to a thread, and from a thread to another thread. Moved from the old
//! readiness-based tests (`tests/message.rs`). The path that carries a socket over is checked by
//! `a_detached_socket_is_attached_on_another_thread` in `runtime`.

use crate::common::TIMEOUT;
use corgio::{Builder, Completion, Context, Handler, SendError, Sock};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const THREADS: usize = 3;

// A handler that reports each received message to the test as (its own thread number, message) and passes it
// to the next thread if any count remains.
struct Hop {
    seen: mpsc::Sender<(usize, u32)>,
}

impl Handler for Hop {
    type Message = u32;

    fn accepted(&mut self, _cx: &mut Context<'_, u32>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, u32>, _token: u64, _completion: Completion) {}

    fn message(&mut self, cx: &mut Context<'_, u32>, hops_left: u32) {
        self.seen.send((cx.thread(), hops_left)).unwrap();
        if hops_left > 0 {
            let next = (cx.thread() + 1) % cx.threads();
            cx.handle().send(next, hops_left - 1).unwrap();
        }
    }
}

#[test]
fn messages_arrive_exactly_once() {
    let (seen, reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(THREADS)
        .start(move |_cx| Hop { seen: seen.clone() })
        .unwrap();
    assert_eq!(runtime.handle().threads(), THREADS);

    // One message sent from outside to thread 0 is passed on five more times around the threads.
    runtime.handle().send(0, 5).unwrap();
    let expected = [(0, 5), (1, 4), (2, 3), (0, 2), (1, 1), (2, 0)];
    for report in expected {
        assert_eq!(reports.recv_timeout(TIMEOUT).unwrap(), report);
    }

    // From outside, one per thread, sent with a cloned handle from another thread outside the runtime.
    let handle = runtime.handle().clone();
    std::thread::spawn(move || {
        for thread in 0..THREADS {
            handle.send(thread, 0).unwrap();
        }
    })
    .join()
    .unwrap();
    let mut direct: Vec<_> = (0..THREADS)
        .map(|_| reports.recv_timeout(TIMEOUT).unwrap())
        .collect();
    direct.sort_unstable();
    assert_eq!(direct, [(0, 0), (1, 0), (2, 0)]);

    // Nothing more must arrive. After stopping, all handlers (the sending ends) are dropped and the channel
    // closes.
    runtime.stop();
    runtime.join().unwrap();
    assert_eq!(reports.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

#[test]
fn sending_to_a_stopped_runtime_returns_the_message() {
    let (seen, _reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Hop { seen: seen.clone() })
        .unwrap();
    let handle = runtime.handle().clone();
    runtime.stop();
    runtime.join().unwrap();

    let SendError(returned) = handle.send(0, 42).unwrap_err();
    assert_eq!(returned, 42);
}

// A handler that reports each received number to the test. When it receives 0, it first holds the thread
// for a moment.
struct Record {
    seen: mpsc::Sender<u32>,
}

impl Handler for Record {
    type Message = u32;

    fn accepted(&mut self, _cx: &mut Context<'_, u32>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, u32>, _token: u64, _completion: Completion) {}

    fn message(&mut self, _cx: &mut Context<'_, u32>, number: u32) {
        if number == 0 {
            std::thread::sleep(Duration::from_millis(200));
        }
        self.seen.send(number).unwrap();
    }
}

#[test]
fn burst_larger_than_one_inbox_batch_arrives_in_order() {
    let (seen, reports) = mpsc::channel();
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Record { seen: seen.clone() })
        .unwrap();

    // While the first message holds the thread, the rest pile up in the message queue. There are more than the
    // limit taken out per round (256), so they must be taken out over several rounds, and still none may be
    // missing, duplicated, or reordered.
    const MESSAGES: u32 = 1000;
    for number in 0..MESSAGES {
        runtime.handle().send(0, number).unwrap();
    }
    for number in 0..MESSAGES {
        assert_eq!(reports.recv_timeout(TIMEOUT).unwrap(), number);
    }

    runtime.stop();
    runtime.join().unwrap();
    assert_eq!(reports.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

// A handler that counts the messages it receives.
struct Count {
    arrived: Arc<AtomicUsize>,
}

impl Handler for Count {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, ()>, _token: u64, _completion: Completion) {}

    fn message(&mut self, _cx: &mut Context<'_, ()>, _message: ()) {
        self.arrived.fetch_add(1, Relaxed);
    }
}

/// Defect caught: mail put in while the thread empties its queue or goes back to sleep stays there with nothing
/// to wake the thread. A sender wakes the thread only if no wake is on its way, so the thread must say "wake me
/// again" before it takes its mail out; saying it after the queue was seen empty strands mail put in between.
/// (`mail_put_in_behind_a_pending_wake_does_not_wake_again_and_all_of_it_arrives` in `src/poll/run.rs` pins that
/// order; this test looks for stranded mail under real timing.)
///
/// In each round two threads send one message each, the second a varying moment after the first so that it
/// arrives around the time the thread finishes with the first. Then nobody sends until both have arrived, so
/// mail left behind in any round fails the test instead of being picked up by the wake of a later message.
#[test]
fn mail_sent_as_the_thread_goes_back_to_sleep_is_never_left_in_the_queue() {
    const ROUNDS: usize = 50_000;
    // The second sender's delay sweeps this many steps of busy work.
    const STEPS: usize = 256;
    let arrived = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&arrived);
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| Count {
            arrived: Arc::clone(&counter),
        })
        .unwrap();

    // The main thread and the two senders meet at the barrier at the start of each round.
    let barrier = Barrier::new(3);
    let stop = AtomicBool::new(false);
    let stranded = thread::scope(|scope| {
        for late in [false, true] {
            let (handle, barrier, stop) = (runtime.handle().clone(), &barrier, &stop);
            scope.spawn(move || {
                for round in 0.. {
                    barrier.wait();
                    if stop.load(Relaxed) {
                        return;
                    }
                    if late {
                        for _ in 0..round % STEPS {
                            std::hint::spin_loop();
                        }
                    }
                    handle.send(0, ()).unwrap();
                }
            });
        }
        let mut stranded = None;
        'rounds: for round in 0..ROUNDS {
            barrier.wait();
            let expected = 2 * (round + 1);
            let deadline = Instant::now() + TIMEOUT;
            while arrived.load(Relaxed) < expected {
                if Instant::now() >= deadline {
                    stranded = Some((round, arrived.load(Relaxed), expected));
                    break 'rounds;
                }
                std::hint::spin_loop();
            }
        }
        // Lets the senders end, also when a round failed: a panic in here would wait for them forever.
        stop.store(true, Relaxed);
        barrier.wait();
        stranded
    });

    runtime.stop();
    runtime.join().unwrap();
    if let Some((round, arrived, expected)) = stranded {
        panic!("round {round}: {arrived} of {expected} messages arrived");
    }
}

// The application owns the work counter. A turn is a signal to drain it, and
// must not synthesize a message or depend on another socket or timer wake.
#[test]
fn remote_turns_wake_the_right_worker_and_rearm_under_contention() {
    struct Drain {
        pending: Arc<[AtomicUsize; 2]>,
        report: mpsc::Sender<(usize, usize)>,
    }
    impl Handler for Drain {
        type Message = ();
        fn accepted(&mut self, _: &mut Context<'_, ()>, _: usize, _: Sock) {
            unreachable!()
        }
        fn completed(&mut self, _: &mut Context<'_, ()>, _: u64, _: Completion) {
            unreachable!()
        }
        fn message(&mut self, _: &mut Context<'_, ()>, _: ()) {
            panic!("unexpected message")
        }
        fn after_completions(&mut self, cx: &mut Context<'_, ()>) {
            let n = self.pending[cx.thread()].swap(0, std::sync::atomic::Ordering::AcqRel);
            if n != 0 {
                self.report.send((cx.thread(), n)).unwrap();
            }
        }
    }
    let pending = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let (report, rx) = mpsc::channel();
    let work = pending.clone();
    let runtime = Builder::new()
        .threads(2)
        .start(move |_| Drain {
            pending: work.clone(),
            report: report.clone(),
        })
        .unwrap();
    for worker in [1, 0, 1] {
        thread::scope(|scope| {
            for _ in 0..4 {
                let pending = pending.clone();
                let handle = runtime.handle().clone();
                scope.spawn(move || {
                    for _ in 0..500 {
                        pending[worker].fetch_add(1, std::sync::atomic::Ordering::Release);
                        handle.request_turn(worker).unwrap();
                    }
                });
            }
        });
        let mut total = 0;
        while total < 2000 {
            let (id, count) = rx.recv_timeout(TIMEOUT).unwrap();
            assert_eq!(id, worker);
            total += count;
        }
        assert_eq!(total, 2000);
    }
    runtime.stop();
    runtime.join_timeout(TIMEOUT).unwrap();
}
