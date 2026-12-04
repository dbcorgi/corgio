//! A timer fires on time even when signals keep interrupting the thread's poll.
//!
//! This test installs a signal handler in the process. Each test file runs in its own process, so this file has
//! only one test to keep the effect from spreading to other tests.

// Unix only. Windows has no signal that interrupts a waiting thread's system call (EINTR). The code that handles
// an interrupted poll is covered on every OS by the test in `src/poll/wait.rs`
// (`interrupted_poll_ends_the_wait_instead_of_repeating_it`), and `tests/runtime/timer.rs` checks on Windows too
// that timers fire on time.
#![cfg(unix)]

use corgio::{Builder, Completion, Context, Handler, Io, Runtime, Sock, TimerId};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// A [`Builder`] set to the path the test chose (`CORGIO_TEST_IO`: `poll`, `uring`, `auto`; `auto` if unset).
/// The same as the function of the same name in `tests/runtime/common`.
fn builder() -> Builder {
    let io = match std::env::var("CORGIO_TEST_IO").as_deref() {
        Err(_) | Ok("auto") => Io::Auto,
        Ok("poll") => Io::Poll,
        Ok("uring") => Io::Uring,
        Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
    };
    Builder::new().io(io)
}

/// Asserts that the runtime runs on the path the test requires.
fn check_io<M>(runtime: &Runtime<M>) {
    if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") {
        assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
    }
    if std::env::var("CORGIO_TEST_IO").as_deref() == Ok("poll") {
        assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
    }
}

const TIMEOUT: Duration = Duration::from_secs(10);
// The timer's delay, and a signal interval much shorter than it.
const DELAY: Duration = Duration::from_millis(300);
const SIGNAL_EVERY: Duration = Duration::from_millis(20);
// The upper bound on how long signals are sent. They stop earlier once the timer fires.
const SIGNAL_FOR: Duration = Duration::from_secs(5);
// How late the timer may fire past its deadline. If it fired only after the signals stopped, it is far later
// than this.
const LATE: Duration = Duration::from_secs(2);

// A signal handler that does nothing. With a handler installed, a signal does not end the process; it only
// interrupts the system call the receiving thread was in (EINTR).
extern "C" fn ignore(_signal: libc::c_int) {}

// A handler that sets a timer to fire after the time it receives in a message, and reports the time when it
// fires.
struct Alarm {
    fired: mpsc::Sender<Instant>,
}

impl Handler for Alarm {
    type Message = Duration;

    fn accepted(&mut self, _cx: &mut Context<'_, Duration>, _listener: usize, _sock: Sock) {}

    fn completed(&mut self, _cx: &mut Context<'_, Duration>, _token: u64, _completion: Completion) {
    }

    fn message(&mut self, cx: &mut Context<'_, Duration>, delay: Duration) {
        cx.set_timer_after(delay, 0);
    }

    fn timer(&mut self, _cx: &mut Context<'_, Duration>, _timer: TimerId, _data: usize) {
        self.fired.send(Instant::now()).unwrap();
    }
}

#[test]
fn timer_fires_on_time_while_signals_keep_interrupting_poll() {
    let (fired, fires) = mpsc::channel();
    let (thread_id, thread_ids) = mpsc::channel();
    let runtime = builder()
        .threads(1)
        .start(move |_cx| {
            // SAFETY: pthread_self takes no arguments and cannot fail. It returns the identifier of the calling
            // thread.
            thread_id.send(unsafe { libc::pthread_self() }).unwrap();
            Alarm {
                fired: fired.clone(),
            }
        })
        .unwrap();
    check_io(&runtime);
    let event_loop = thread_ids.recv_timeout(TIMEOUT).unwrap();

    let handler = ignore as extern "C" fn(libc::c_int) as libc::sighandler_t;
    // SAFETY: the handler is a function that touches no state, so it is safe to call at any point.
    let previous = unsafe { libc::signal(libc::SIGUSR1, handler) };
    assert_ne!(previous, libc::SIG_ERR);

    let set_at = Instant::now();
    runtime.handle().send(0, DELAY).unwrap();

    // Until the timer fires, sends signals to that thread at an interval much shorter than the time left until
    // the deadline. An implementation that calls an interrupted poll again with the timeout it first measured
    // would not fire the timer until the signals stop.
    let done = AtomicBool::new(false);
    let fired_at = thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Relaxed) && set_at.elapsed() < SIGNAL_FOR {
                // SAFETY: the event loop thread lives until this test stops the runtime, and the runtime stops
                // only after this thread ends. So the identifier belongs to a live thread.
                let sent = unsafe { libc::pthread_kill(event_loop, libc::SIGUSR1) };
                assert_eq!(sent, 0);
                thread::sleep(SIGNAL_EVERY);
            }
        });
        let fired_at = fires.recv_timeout(TIMEOUT);
        done.store(true, Relaxed);
        fired_at.unwrap()
    });

    let waited = fired_at - set_at;
    assert!(waited >= DELAY, "fired after {waited:?}");
    assert!(waited < DELAY + LATE, "fired after {waited:?}");

    runtime.stop();
    runtime.join().unwrap();
}
