//! 멈추기: 손잡이로 몇 번이든 멈출 수 있고, 런타임을 버리면 멈추고 기다리며, 스레드 하나가 패닉하면 런타임
//! 전체가 멈춘다. 옛 준비 방식 테스트(`tests/stop.rs`)에서 옮겼다. 자던 스레드가 곧바로 끝나는지는
//! `runtime`의 `stop_ends_idle_threads_promptly`가 본다.

use crate::common::builder;
use corgio::{Completion, Context, Handler, Sock};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const THREADS: usize = 4;
// "곧바로"의 기준. 자던 스레드를 깨워 끝내는 데는 보통 1밀리초도 걸리지 않는다. 느린 CI를 감안해 넉넉히 잡는다.
const PROMPT: Duration = Duration::from_secs(2);

// 버려진 횟수를 세는 핸들러. 메시지를 받으면 패닉한다.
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

    // 누구도 stop을 부르지 않았지만, 패닉한 스레드가 나머지를 멈추므로 join은 돌아온다.
    let begin = Instant::now();
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    assert!(begin.elapsed() < PROMPT);

    let payload = joined.expect_err("join re-raises the handler's panic");
    let message = payload.downcast_ref::<String>().expect("panic message");
    assert!(message.contains("deliberate panic"));
    assert_eq!(dropped.load(Relaxed), THREADS);
}
