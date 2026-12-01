//! 멈추기: 일이 없어 자고 있는 스레드도 곧바로 끝나고, 스레드 하나가 패닉하면 런타임 전체가 멈춘다.

use dbcorgi_pool::{Builder, Context, Handler, Id, Ready};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const THREADS: usize = 4;
// "곧바로"의 기준. 자던 스레드를 깨워 끝내는 데는 보통 1밀리초도 걸리지 않는다. 느린 CI를 감안해 넉넉히 잡는다.
const PROMPT: Duration = Duration::from_secs(2);

// 불린 횟수와 버려진 횟수를 세는 핸들러. 메시지를 받으면 패닉한다.
struct Probe {
    calls: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

impl Handler for Probe {
    type Message = &'static str;

    fn ready(&mut self, _cx: &mut Context<'_, Self::Message>, _id: Id, _ready: Ready) {
        self.calls.fetch_add(1, Relaxed);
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

struct Started {
    runtime: dbcorgi_pool::Runtime<&'static str>,
    created: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

fn start() -> Started {
    let created = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let counters = (
        Arc::clone(&created),
        Arc::clone(&calls),
        Arc::clone(&dropped),
    );
    let runtime = Builder::new()
        .threads(THREADS)
        .listen("127.0.0.1:0".parse().unwrap())
        .start(move |_cx| {
            counters.0.fetch_add(1, Relaxed);
            Probe {
                calls: Arc::clone(&counters.1),
                dropped: Arc::clone(&counters.2),
            }
        })
        .unwrap();
    Started {
        runtime,
        created,
        calls,
        dropped,
    }
}

#[test]
fn stop_joins_idle_threads_promptly() {
    let Started {
        runtime,
        created,
        calls,
        dropped,
    } = start();
    // 모든 스레드가 Poll에서 잠들 시간을 준다.
    thread::sleep(Duration::from_millis(200));

    let begin = Instant::now();
    runtime.stop();
    runtime.join().unwrap();
    let took = begin.elapsed();

    assert!(took < PROMPT, "stop and join took {took:?}");
    assert_eq!(created.load(Relaxed), THREADS, "one handler per thread");
    assert_eq!(
        dropped.load(Relaxed),
        THREADS,
        "every handler is dropped when its thread ends"
    );
    assert_eq!(calls.load(Relaxed), 0, "idle threads are not called");
}

#[test]
fn stop_is_idempotent_and_works_from_a_handle() {
    let Started {
        runtime, dropped, ..
    } = start();
    let handle = runtime.handle().clone();
    // join으로 막혀 있는 스레드 대신 다른 스레드가 손잡이로 멈춘다.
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
    let Started {
        runtime, dropped, ..
    } = start();
    let begin = Instant::now();
    drop(runtime);
    assert!(begin.elapsed() < PROMPT);
    assert_eq!(dropped.load(Relaxed), THREADS);
}

#[test]
fn handler_panic_stops_every_thread_and_resurfaces_in_join() {
    let Started {
        runtime, dropped, ..
    } = start();
    runtime
        .handle()
        .send(1, "deliberate panic in a handler (expected by the test)")
        .unwrap();

    // 누구도 stop을 부르지 않았지만, 패닉한 스레드가 나머지를 멈추므로 join은 돌아온다.
    let begin = Instant::now();
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    assert!(begin.elapsed() < PROMPT);

    let payload = joined.expect_err("join re-raises the handler's panic");
    let message = payload.downcast_ref::<String>().expect("panic message");
    assert!(message.contains("deliberate panic"));
    assert_eq!(dropped.load(Relaxed), THREADS);
}
