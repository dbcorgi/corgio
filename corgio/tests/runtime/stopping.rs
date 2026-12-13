//! Waiting for the runtime from one of its own threads. A thread cannot wait for itself, so `join` must report
//! that call and the runtime's drop must leave that thread out, instead of waiting forever or failing. Both must
//! still wait for the other threads: thread 1's handler reports its end from its drop and then keeps itself from
//! finishing until the test lets it, so a call that does not wait for thread 1 reports before that end.

use crate::common::TIMEOUT;
use corgio::{Builder, Context, Handler, Runtime, Sock};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

// The work a test runs on thread 0.
type Action = Box<dyn FnOnce() + Send>;

// What the test thread observes: a handler's end (its drop, which runs after its thread's loop ended), or the
// result of the call under test.
#[derive(Debug)]
enum Event {
    Ended(usize),
    Joined(Option<io::ErrorKind>, String),
    Dropped(bool),
}

// A handler that runs the actions it is sent and reports its thread's end. Thread 1's handler waits, after
// reporting its end, to be let go: a call that waits for thread 1 cannot report before that end, so the two
// events cannot arrive in the other order by timing alone.
struct Inspector {
    thread: usize,
    events: mpsc::Sender<Event>,
    released: Option<mpsc::Receiver<()>>,
}

impl Handler for Inspector {
    type Message = Action;

    fn accepted(&mut self, _cx: &mut Context<'_, Action>, _listener: usize, _sock: Sock) {}

    fn completed(
        &mut self,
        _cx: &mut Context<'_, Action>,
        _token: u64,
        _completion: corgio::Completion,
    ) {
    }

    fn message(&mut self, _cx: &mut Context<'_, Action>, action: Action) {
        action();
    }
}

impl Drop for Inspector {
    fn drop(&mut self) {
        let _ = self.events.send(Event::Ended(self.thread));
        if let Some(released) = &self.released {
            // A test that fails before letting go must not hang: the timeout ends this wait.
            let _ = released.recv_timeout(TIMEOUT);
        }
    }
}

struct Fixture {
    runtime: Runtime<Action>,
    events: mpsc::Sender<Event>,
    watched: mpsc::Receiver<Event>,
    release: mpsc::Sender<()>,
}

// Starts a two-thread runtime of `Inspector`.
fn inspected_runtime() -> Fixture {
    let (events, watched) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let released = Arc::new(Mutex::new(Some(released)));
    let reports = events.clone();
    let runtime = Builder::new()
        .threads(2)
        .start(move |cx| Inspector {
            thread: cx.thread(),
            events: reports.clone(),
            released: if cx.thread() == 1 {
                released.lock().unwrap().take()
            } else {
                None
            },
        })
        .unwrap();
    Fixture {
        runtime,
        events,
        watched,
        release,
    }
}

// Waits for thread 1's end, which proves the call under test waited for it, then checks that the call has not
// reported while thread 1 is still held, lets thread 1 go, and returns the call's report. A call that does not
// wait reports either before thread 1 ends or during the 300 ms it is held after that, and this panics with that
// report.
fn waited_for_thread_one(watched: &mpsc::Receiver<Event>, release: mpsc::Sender<()>) -> Event {
    let first = watched
        .recv_timeout(TIMEOUT)
        .expect("the call under test did not return");
    match first {
        Event::Ended(1) => {
            // Thread 1 is held in its drop, so a call that waits for it cannot report yet. The send must happen
            // before the assert so that a failure does not leave thread 1 waiting for its own timeout.
            let early = watched.recv_timeout(Duration::from_millis(300));
            let _ = release.send(());
            assert!(
                early.is_err(),
                "the call returned while thread 1 was still held: {early:?}"
            );
            watched
                .recv_timeout(TIMEOUT)
                .expect("the call under test did not return")
        }
        other => {
            let _ = release.send(());
            panic!("the call returned before thread 1 ended: {other:?}")
        }
    }
}

/// Catches a `join` from a runtime thread that waits for the thread running it: it must stop the runtime, wait
/// for the other threads (thread 1 must have ended), and return the error saying it was called from a runtime
/// thread. A panic or an `Ok` is reported too, so the old code fails this instead of hanging.
#[test]
fn join_from_a_runtime_thread_does_not_wait_for_itself() {
    let Fixture {
        runtime,
        events,
        watched,
        release,
    } = inspected_runtime();
    let handle = runtime.handle().clone();
    handle
        .send(
            0,
            Box::new(move || {
                let outcome = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
                let (kind, text) = match outcome {
                    Ok(Ok(())) => (None, String::from("join returned Ok")),
                    Ok(Err(error)) => (Some(error.kind()), error.to_string()),
                    Err(_) => (None, String::from("join panicked")),
                };
                let _ = events.send(Event::Joined(kind, text));
            }),
        )
        .unwrap();
    match waited_for_thread_one(&watched, release) {
        Event::Joined(Some(kind), text) => {
            assert_eq!(
                kind,
                io::ErrorKind::Other,
                "join must return an error of kind Other, got: {text}"
            );
            assert!(
                text.contains("one of the runtime's own threads"),
                "join must say it was called from a runtime thread, got: {text}"
            );
        }
        Event::Joined(None, text) => panic!("join panicked or returned Ok: {text}"),
        other => panic!("expected join's report, got {other:?}"),
    }
}

/// Catches dropping the runtime on one of its own threads waiting for that thread: the drop must stop the
/// runtime, wait for the other threads only (thread 1 must have ended), and return. A panic is reported too, so
/// the old code fails this instead of hanging.
#[test]
fn dropping_the_runtime_on_a_runtime_thread_does_not_wait_for_itself() {
    let Fixture {
        runtime,
        events,
        watched,
        release,
    } = inspected_runtime();
    let handle = runtime.handle().clone();
    handle
        .send(
            0,
            Box::new(move || {
                let returned = panic::catch_unwind(AssertUnwindSafe(move || drop(runtime))).is_ok();
                let _ = events.send(Event::Dropped(returned));
            }),
        )
        .unwrap();
    match waited_for_thread_one(&watched, release) {
        Event::Dropped(true) => {}
        Event::Dropped(false) => panic!("dropping the runtime on one of its own threads panicked"),
        other => panic!("expected the drop's report, got {other:?}"),
    }
}

// A value whose drop holds its thread until the test lets it go, and reports that it has started.
struct SlowDrop {
    started: mpsc::Sender<()>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

impl Drop for SlowDrop {
    fn drop(&mut self) {
        let _ = self.started.send(());
        if let Some(release) = self.release.lock().unwrap().take() {
            let _ = release.recv_timeout(TIMEOUT);
        }
    }
}

thread_local! {
    // Set by the handler on its runtime thread; dropped with the thread's thread-local values, after the loop.
    static SLOW: std::cell::RefCell<Option<SlowDrop>> = const { std::cell::RefCell::new(None) };
}

// A handler that puts a `SlowDrop` in its thread's thread-local storage when it is created.
struct Registers;

impl Handler for Registers {
    type Message = ();

    fn accepted(&mut self, _cx: &mut Context<'_, ()>, _listener: usize, _sock: Sock) {}

    fn completed(
        &mut self,
        _cx: &mut Context<'_, ()>,
        _token: u64,
        _completion: corgio::Completion,
    ) {
    }
}

/// Catches a `join_timeout` held up by thread-local destructors: they run after the thread's loop and handler
/// have ended and can take any time, so the call must return within its timeout while one of them still runs.
#[test]
fn join_timeout_does_not_wait_for_thread_local_destructors() {
    let (started, dropping) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let slow = Mutex::new(Some(SlowDrop {
        started,
        release: Mutex::new(Some(released)),
    }));
    let runtime = Builder::new()
        .threads(1)
        .start(move |_cx| {
            let value = slow.lock().unwrap().take();
            SLOW.with(|slot| *slot.borrow_mut() = value);
            Registers
        })
        .unwrap();
    runtime.stop();
    let start = std::time::Instant::now();
    // Long enough for a slow machine to end the thread; the destructor keeps it past that until it is let go
    // below, so an implementation that waits for it times out.
    let joined = runtime.join_timeout(Duration::from_secs(5));
    let elapsed = start.elapsed();
    // The destructor ran (or runs) on the runtime thread; let it end.
    dropping.recv_timeout(TIMEOUT).unwrap();
    release.send(()).unwrap();
    joined.unwrap();
    assert!(
        elapsed < Duration::from_secs(8),
        "join_timeout(5 s) took {elapsed:?}"
    );
}
