//! 신호가 스레드의 poll을 거듭 끊어도 타이머는 제때 울린다.
//!
//! 이 테스트는 프로세스에 신호 처리기를 단다. 테스트 파일마다 프로세스가 따로이므로, 다른 테스트에 번지지
//! 않도록 이 파일에는 테스트를 하나만 둔다.

// 유닉스에서만 한다. Windows에는 기다리는 스레드의 시스템 콜을 끊는 신호(EINTR)가 없다. 끊긴 poll을 다루는
// 코드는 `src/poll/wait.rs`의 테스트(`interrupted_poll_ends_the_wait_instead_of_repeating_it`)가 OS를 가리지
// 않고 보고, 타이머가 제때 울리는지는 `tests/runtime/timer.rs`가 Windows에서도 본다.
#![cfg(unix)]

use corgio::{Builder, Completion, Context, Handler, Io, Runtime, Sock, TimerId};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

/// 테스트가 고른 길로 설정한 [`Builder`](`CORGIO_TEST_IO`: `poll`, `uring`, `auto`, 없으면 `auto`).
/// `tests/runtime/common`의 같은 이름 함수와 같다.
fn builder() -> Builder {
    let io = match std::env::var("CORGIO_TEST_IO").as_deref() {
        Err(_) | Ok("auto") => Io::Auto,
        Ok("poll") => Io::Poll,
        Ok("uring") => Io::Uring,
        Ok(other) => panic!("CORGIO_TEST_IO must be poll, uring or auto, not {other:?}"),
    };
    Builder::new().io(io)
}

/// 런타임이 테스트가 요구한 길로 도는지 단언한다.
fn check_io<M>(runtime: &Runtime<M>) {
    if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") {
        assert_eq!(runtime.io(), Io::Uring, "CORGIO_TEST_REQUIRE_URING=1");
    }
    if std::env::var("CORGIO_TEST_IO").as_deref() == Ok("poll") {
        assert_eq!(runtime.io(), Io::Poll, "CORGIO_TEST_IO=poll");
    }
}

const TIMEOUT: Duration = Duration::from_secs(10);
// 타이머의 지연과, 그보다 훨씬 짧은 신호 간격.
const DELAY: Duration = Duration::from_millis(300);
const SIGNAL_EVERY: Duration = Duration::from_millis(20);
// 신호를 보내는 시간의 상한. 타이머가 울리면 그 전에 그친다.
const SIGNAL_FOR: Duration = Duration::from_secs(5);
// 타이머가 기한보다 늦어도 되는 폭. 신호가 그치고 나서야 울렸다면 이보다 훨씬 늦다.
const LATE: Duration = Duration::from_secs(2);

// 아무 일도 하지 않는 신호 처리기. 처리기가 달려 있으면 신호는 프로세스를 끝내지 않고, 받은 스레드가
// 하던 시스템 콜만 끊는다(EINTR).
extern "C" fn ignore(_signal: libc::c_int) {}

// 메시지로 받은 시간 뒤에 울릴 타이머를 걸고, 울리면 그 시각을 알리는 핸들러.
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
            // SAFETY: pthread_self는 인자가 없고 실패하지 않는다. 부른 스레드 자신의 식별자를 돌려준다.
            thread_id.send(unsafe { libc::pthread_self() }).unwrap();
            Alarm {
                fired: fired.clone(),
            }
        })
        .unwrap();
    check_io(&runtime);
    let event_loop = thread_ids.recv_timeout(TIMEOUT).unwrap();

    let handler = ignore as extern "C" fn(libc::c_int) as libc::sighandler_t;
    // SAFETY: 처리기는 아무 상태도 건드리지 않는 함수라 어느 시점에 불려도 안전하다.
    let previous = unsafe { libc::signal(libc::SIGUSR1, handler) };
    assert_ne!(previous, libc::SIG_ERR);

    let set_at = Instant::now();
    runtime.handle().send(0, DELAY).unwrap();

    // 타이머가 울릴 때까지, 기한까지 남은 시간보다 훨씬 짧은 간격으로 그 스레드에 신호를 보낸다.
    // 끊긴 poll을 처음 잰 제한 시간으로 다시 부르는 구현이라면 신호가 그칠 때까지 타이머가 울리지 않는다.
    let done = AtomicBool::new(false);
    let fired_at = thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Relaxed) && set_at.elapsed() < SIGNAL_FOR {
                // SAFETY: 이벤트 루프 스레드는 이 테스트가 런타임을 멈출 때까지 살아 있고, 멈추는 것은
                // 이 스레드가 끝난 뒤다. 그러니 식별자는 살아 있는 스레드의 것이다.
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
