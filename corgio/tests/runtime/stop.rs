//! Stopping: the handle can stop the runtime any number of times, dropping the runtime stops it and waits, and
//! if one thread panics the whole runtime stops. Moved from the old readiness-based tests (`tests/stop.rs`).
//! Whether a sleeping thread ends promptly is checked by `stop_ends_idle_threads_promptly` in `runtime`.

use crate::common::builder;
use corgio::{Completion, Context, Handler, Sock};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const THREADS: usize = 4;
// The bound for "promptly". Waking a sleeping thread and ending it usually takes less than 1 millisecond. It is
// set generously to allow for slow CI.
const PROMPT: Duration = Duration::from_secs(2);

// A handler that counts how many times it is dropped. It panics when it receives a message.
struct Probe {
    dropped: Arc<AtomicUsize>,
}

impl Handler for Probe {
    type Message = &'static str;

    fn accepted(&mut self, _cx: &mut Context<'_, Self::Message>, _listener: usize, _sock: Sock) {}

    fn completed(
        &mut self,
        _cx: &mut Context<'_, Self::Message>,
        _token: u64,
        _completion: Completion,
    ) {
    }

    fn message(&mut self, _cx: &mut Context<'_, Self::Message>, message: &'static str) {
        panic!("{message}");
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Relaxed);
    }
}

fn start() -> (corgio::Runtime<&'static str>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&dropped);
    let runtime = builder()
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| Probe {
            dropped: Arc::clone(&counter),
        })
        .unwrap();
    (runtime, dropped)
}

#[test]
fn stop_is_idempotent_and_works_from_a_handle() {
    let (runtime, dropped) = start();
    let handle = runtime.handle().clone();
    // Instead of the thread blocked in join, another thread stops the runtime with the handle.
    let stopper = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        handle.stop();
        handle.stop();
    });
    runtime.join().unwrap();
    stopper.join().unwrap();
    assert_eq!(dropped.load(Relaxed), THREADS);
}

#[test]
fn dropping_the_runtime_stops_and_joins() {
    let (runtime, dropped) = start();
    let begin = Instant::now();
    drop(runtime);
    assert!(begin.elapsed() < PROMPT);
    assert_eq!(dropped.load(Relaxed), THREADS);
}

#[test]
fn handler_panic_stops_every_thread_and_resurfaces_in_join() {
    let (runtime, dropped) = start();
    runtime
        .handle()
        .send(1, "deliberate panic in a handler (expected by the test)")
        .unwrap();

    // Nobody calls stop, but the panicking thread stops the rest, so join returns.
    let begin = Instant::now();
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    assert!(begin.elapsed() < PROMPT);

    let payload = joined.expect_err("join re-raises the handler's panic");
    let message = payload.downcast_ref::<String>().expect("panic message");
    assert!(message.contains("deliberate panic"));
    assert_eq!(dropped.load(Relaxed), THREADS);
}
