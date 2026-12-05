//! Messages: from outside the runtime to a thread, and from a thread to another thread. Moved from the old
//! readiness-based tests (`tests/message.rs`). The path that carries a socket over is checked by
//! `a_detached_socket_is_attached_on_another_thread` in `runtime`.

use crate::common::TIMEOUT;
use corgio::{Builder, Completion, Context, Handler, SendError, Sock};
use std::sync::mpsc;
use std::time::Duration;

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
