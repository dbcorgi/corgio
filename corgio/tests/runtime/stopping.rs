//! Waiting for the runtime from one of its own threads. A thread cannot wait for itself, so `join` must report
//! that call and the runtime's drop must leave that thread out, instead of waiting forever or failing. Both must
//! still wait for the other threads, which the job below a blocked thread checks.

use crate::common::{Job, Server, TIMEOUT};
use corgio::Handle;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

// How long thread 1 stays inside its job. It is long enough that the call under test is made while the job is
// still running, so that joining thread 1 and not joining it can be told apart.
const BUSY: Duration = Duration::from_millis(500);

// Keeps thread 1 busy inside a job that cannot be interrupted by `stop`, so a call that waits for the other
// threads cannot return before `finished` is set. Returns after the job has started.
fn occupy_thread_one(handle: &Handle<Job>, finished: Arc<AtomicBool>) {
    let (started, inside) = mpsc::channel();
    handle
        .send(
            1,
            Job(Box::new(move |_tester, _cx| {
                started.send(()).unwrap();
                thread::sleep(BUSY);
                finished.store(true, Ordering::SeqCst);
            })),
        )
        .unwrap();
    inside
        .recv_timeout(TIMEOUT)
        .expect("thread 1 did not start the job");
}

/// Catches a `join` from a runtime thread that waits for the thread running it: it must stop the runtime, wait
/// for the other threads (the busy job of thread 1 must have finished), and return the error saying it was
/// called from a runtime thread. A panic or an `Ok` is reported too, so the old code fails this instead of
/// hanging.
#[test]
fn join_from_a_runtime_thread_does_not_wait_for_itself() {
    let Server { runtime, .. } = Server::start(2);
    let handle = runtime.handle().clone();
    let finished = Arc::new(AtomicBool::new(false));
    occupy_thread_one(&handle, Arc::clone(&finished));
    let (reported, report) = mpsc::channel();
    handle
        .send(
            0,
            Job(Box::new(move |_tester, _cx| {
                let outcome = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
                let other_finished = finished.load(Ordering::SeqCst);
                let (kind, text) = match outcome {
                    Ok(Ok(())) => (None, String::from("join returned Ok")),
                    Ok(Err(error)) => (Some(error.kind()), error.to_string()),
                    Err(_) => (None, String::from("join panicked")),
                };
                reported.send((kind, text, other_finished)).unwrap();
            })),
        )
        .unwrap();
    let (kind, text, other_finished) = report
        .recv_timeout(TIMEOUT)
        .expect("join did not return on a runtime thread");
    assert_eq!(
        kind,
        Some(io::ErrorKind::Other),
        "join must return an error of kind Other, got: {text}"
    );
    assert!(
        text.contains("one of the runtime's own threads"),
        "join must say it was called from a runtime thread, got: {text}"
    );
    assert!(
        other_finished,
        "join returned before thread 1 finished, so it did not wait for the other threads"
    );
}

/// Catches dropping the runtime on one of its own threads waiting for that thread: the drop must stop the
/// runtime, wait for the other threads only (the busy job of thread 1 must have finished), and return. A panic
/// is reported too, so the old code fails this instead of hanging.
#[test]
fn dropping_the_runtime_on_a_runtime_thread_does_not_wait_for_itself() {
    let Server { runtime, .. } = Server::start(2);
    let handle = runtime.handle().clone();
    let finished = Arc::new(AtomicBool::new(false));
    occupy_thread_one(&handle, Arc::clone(&finished));
    let (reported, report) = mpsc::channel();
    handle
        .send(
            0,
            Job(Box::new(move |_tester, _cx| {
                let returned = panic::catch_unwind(AssertUnwindSafe(move || drop(runtime))).is_ok();
                let other_finished = finished.load(Ordering::SeqCst);
                reported.send((returned, other_finished)).unwrap();
            })),
        )
        .unwrap();
    let (returned, other_finished) = report
        .recv_timeout(TIMEOUT)
        .expect("dropping the runtime did not return on a runtime thread");
    assert!(
        returned,
        "dropping the runtime on one of its own threads panicked"
    );
    assert!(
        other_finished,
        "dropping the runtime returned before thread 1 finished, so it did not wait for the other threads"
    );
}
