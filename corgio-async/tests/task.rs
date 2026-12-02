//! 태스크: 결과 받기, 떼어 놓기, 중단, 다른 스레드에서 깨우기, 끝난 태스크의 waker, 패닉과 그 정책.

mod common;

use common::{run, stop_on_panic, yield_now, TIMEOUT};
use corgio::Builder;
use corgio_async::{sleep, spawn, timeout, JoinError, JoinHandle};
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::future::{pending, Future};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

// 버려질 때 표시를 남기는 값. future가 버려졌는지 보는 데 쓴다.
struct Dropped(Rc<Cell<bool>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

// 버려질 때 패닉하는 값. 태스크가 버려지는 동안의 패닉을 만드는 데 쓴다.
struct PanicOnDrop(&'static str);

impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("{}", self.0);
    }
}

// 다른 스레드가 켜 주기를 기다리는 표시. 기다리는 태스크의 waker를 맡아 둔다.
#[derive(Default)]
struct Signal {
    state: Mutex<(bool, Option<Waker>)>,
}

impl Signal {
    // 표시를 켜고, 기다리던 태스크를 이 스레드에서 깨운다.
    fn set(&self) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            state.0 = true;
            state.1.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    // waker가 맡겨졌는가. 곧, 기다리는 태스크가 이미 한 번 poll됐는가.
    fn has_waiter(&self) -> bool {
        self.state.lock().unwrap().1.is_some()
    }
}

struct Wait(Arc<Signal>);

impl Future for Wait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.0.state.lock().unwrap();
        if state.0 {
            return Poll::Ready(());
        }
        state.1 = Some(cx.waker().clone());
        Poll::Pending
    }
}

// 처음 poll될 때 자기 waker를 밖으로 내보내고 바로 끝나는 future.
struct LeakWaker(mpsc::Sender<Waker>);

impl Future for LeakWaker {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.send(cx.waker().clone()).unwrap();
        Poll::Ready(())
    }
}

// poll된 횟수를 세고 끝나지 않는 future.
struct CountPolls(Rc<Cell<usize>>);

impl Future for CountPolls {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        self.0.set(self.0.get() + 1);
        Poll::Pending
    }
}

// 패닉에 실린 글.
fn message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("(not a string)")
}

#[test]
fn join_handle_returns_the_value_of_the_task() {
    run(1, Builder::new(), |_| async {
        let ran = Rc::new(Cell::new(false));
        let flag = Rc::clone(&ran);
        // Rc를 쥔 future는 Send가 아니다. 태스크는 스레드를 떠나지 않으므로 그래도 된다.
        let handle = spawn(async move {
            flag.set(true);
            yield_now().await;
            7
        });
        // 새 태스크는 spawn 안에서 돌지 않고 큐에 들어간다.
        assert!(!ran.get());
        assert_eq!(handle.await.unwrap(), 7);
        assert!(ran.get());
    });
}

#[test]
fn dropped_handle_detaches_the_task() {
    run(1, Builder::new(), |_| async {
        let finished = Rc::new(Cell::new(false));
        let flag = Rc::clone(&finished);
        drop(spawn(async move {
            // 손잡이가 버려진 뒤에도 여러 번 깨워지며 끝까지 돈다.
            for _ in 0..3 {
                sleep(Duration::from_millis(5)).await;
            }
            flag.set(true);
        }));
        timeout(TIMEOUT, async {
            while !finished.get() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the detached task never finished");
    });
}

#[test]
fn abort_drops_the_future_and_the_handle_reports_it() {
    run(1, Builder::new(), |_| async {
        // 기다리고 있는 태스크를 중단한다.
        let dropped = Rc::new(Cell::new(false));
        let guard = Dropped(Rc::clone(&dropped));
        let handle = spawn(async move {
            let _guard = guard;
            pending::<()>().await;
        });
        yield_now().await;
        handle.abort();
        // abort는 표시만 한다. future는 실행기가 그 태스크를 만질 때 버려진다.
        assert!(!dropped.get());
        let error = handle.await.unwrap_err();
        assert!(error.is_aborted() && !error.is_panic());
        assert!(dropped.get());

        // 한 번도 poll되지 않은 태스크를 중단하면 poll되지 않고 버려진다.
        let polled = Rc::new(Cell::new(false));
        let (flag, dropped) = (Rc::clone(&polled), Rc::new(Cell::new(false)));
        let guard = Dropped(Rc::clone(&dropped));
        let handle = spawn(async move {
            let _guard = guard;
            flag.set(true);
        });
        handle.abort();
        assert!(handle.await.unwrap_err().is_aborted());
        assert!(dropped.get() && !polled.get());

        // 이미 끝난 태스크를 중단하면 아무 일도 없고, 손잡이는 그 결과를 받는다.
        let handle = spawn(async { 3 });
        yield_now().await;
        handle.abort();
        assert_eq!(handle.await.unwrap(), 3);

        // 중단된 태스크가 쓰던 자리를 새 태스크가 써도, 옛 손잡이의 abort는 새 태스크를 건드리지 않는다.
        let old = spawn(pending::<()>());
        old.abort();
        yield_now().await;
        let new = spawn(async {
            yield_now().await;
            5
        });
        old.abort();
        assert_eq!(new.await.unwrap(), 5);
    });
}

#[test]
fn task_can_abort_itself_while_it_runs() {
    run(1, Builder::new(), |_| async {
        // 자기 손잡이로 자기를 중단하고 나서 기다리는 태스크. 그 poll이 돌아온 뒤에 버려지고, 다시
        // poll되지 않는다.
        let own: Rc<RefCell<Option<JoinHandle<u8>>>> = Rc::default();
        let (dropped, went_on) = (Rc::new(Cell::new(false)), Rc::new(Cell::new(false)));
        let (cell, guard, flag) = (
            Rc::clone(&own),
            Dropped(Rc::clone(&dropped)),
            Rc::clone(&went_on),
        );
        let handle = spawn(async move {
            let _guard = guard;
            // 손잡이가 자리에 놓일 때까지 한 번 물러난다.
            yield_now().await;
            cell.borrow().as_ref().expect("placed below").abort();
            // abort는 표시만 하므로 이 poll은 이어서 돈다.
            flag.set(true);
            yield_now().await;
            unreachable!("polled again after it aborted itself");
        });
        *own.borrow_mut() = Some(handle);
        let waited = timeout(TIMEOUT, async {
            while !dropped.get() {
                yield_now().await;
            }
        });
        waited.await.expect("the task was never dropped");
        assert!(went_on.get());
        let handle = own.borrow_mut().take().expect("placed above");
        assert!(handle.await.unwrap_err().is_aborted());

        // 자기를 중단한 그 poll에서 값을 내고 끝나면 중단된 것이 아니다.
        let own: Rc<RefCell<Option<JoinHandle<u8>>>> = Rc::default();
        let finished = Rc::new(Cell::new(false));
        let (cell, flag) = (Rc::clone(&own), Rc::clone(&finished));
        let handle = spawn(async move {
            yield_now().await;
            cell.borrow().as_ref().expect("placed below").abort();
            flag.set(true);
            9
        });
        *own.borrow_mut() = Some(handle);
        while !finished.get() {
            yield_now().await;
        }
        let handle = own.borrow_mut().take().expect("placed above");
        assert_eq!(handle.await.unwrap(), 9);
    });
}

#[test]
fn task_is_woken_from_a_thread_outside_the_runtime() {
    run(1, Builder::new(), |_| async {
        let signal = Arc::new(Signal::default());
        let handle = spawn(Wait(Arc::clone(&signal)));
        yield_now().await;
        assert!(signal.has_waiter());

        let woken_by = Arc::new(AtomicBool::new(false));
        let (remote, flag) = (Arc::clone(&signal), Arc::clone(&woken_by));
        let waker = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            flag.store(true, SeqCst);
            remote.set();
        });
        // 기다리는 동안 이 스레드는 Poll에서 잔다. 다른 스레드의 깨움이 스레드를 깨워야 한다.
        timeout(TIMEOUT, handle)
            .await
            .expect("the wake from another thread was lost")
            .unwrap();
        assert!(woken_by.load(SeqCst));
        waker.join().unwrap();
    });
}

#[test]
fn task_is_woken_from_another_thread_of_the_runtime() {
    let signal = Arc::new(Signal::default());
    run(2, Builder::new(), move |info| {
        let signal = Arc::clone(&signal);
        async move {
            if info.thread() == 0 {
                // 0번 스레드의 태스크가 기다린다.
                timeout(TIMEOUT, Wait(signal))
                    .await
                    .expect("the wake from another runtime thread was lost");
            } else {
                // 1번 스레드의 태스크가, 0번 스레드의 태스크가 기다리기 시작한 뒤에 깨운다. 이 스레드에도
                // 실행기가 있지만 그 waker의 주인이 아니므로 제 큐에 넣으면 안 된다.
                while !signal.has_waiter() {
                    sleep(Duration::from_millis(5)).await;
                }
                signal.set();
            }
        }
    });
}

#[test]
fn wakes_racing_with_the_task_going_to_wait_are_not_lost() {
    run(1, Builder::new(), |_| async {
        // 다른 스레드가 표시를 받자마자 켠다. 켜는 때가 태스크가 기다리기 시작하는 때와 겹친다: 태스크가
        // waker를 맡기기 전일 수도, 맡긴 직후일 수도, 태스크가 아직 돌고 있을 때일 수도 있다.
        let (signals, received) = mpsc::channel::<Arc<Signal>>();
        let waker = thread::spawn(move || {
            for signal in received {
                signal.set();
            }
        });
        for round in 0..2000 {
            let signal = Arc::new(Signal::default());
            signals.send(Arc::clone(&signal)).unwrap();
            if timeout(TIMEOUT, Wait(signal)).await.is_err() {
                panic!("the wake of round {round} was lost");
            }
        }
        drop(signals);
        waker.join().unwrap();
    });
}

#[test]
fn stale_waker_of_a_finished_task_wakes_nothing() {
    run(1, Builder::new(), |_| async {
        // 끝난 태스크의 waker를 쥔다.
        let (leak, leaked) = mpsc::channel();
        spawn(LeakWaker(leak)).await.unwrap();
        let stale = leaked.recv().unwrap();

        // 끝난 태스크의 자리를 새 태스크가 쓴다. 새 태스크는 한 번 poll되고 기다린다.
        let polls = Rc::new(Cell::new(0));
        let waiting = spawn(CountPolls(Rc::clone(&polls)));
        yield_now().await;
        assert_eq!(polls.get(), 1);

        // 주인 스레드에서 깨운다.
        stale.wake_by_ref();
        stale.wake_by_ref();
        sleep(Duration::from_millis(20)).await;
        assert_eq!(polls.get(), 1);

        // 다른 스레드에서 깨운다.
        let remote = stale.clone();
        thread::spawn(move || remote.wake()).join().unwrap();
        sleep(Duration::from_millis(50)).await;
        assert_eq!(polls.get(), 1);

        // waker를 버려도 아무 일이 없고, 새 태스크는 제 손잡이로 중단된다.
        drop(stale);
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_aborted());
    });
}

#[test]
fn join_error_is_an_error_that_crosses_threads_and_converts() {
    fn assert_error<T: Error + Send + Sync + 'static>() {}
    assert_error::<JoinError>();

    run(1, Builder::new(), |_| async {
        // 중단된 태스크의 오류. 다른 오류 타입에 실을 수 있다.
        let handle = spawn(pending::<()>());
        handle.abort();
        let aborted = handle.await.unwrap_err();
        assert_eq!(aborted.to_string(), "task was aborted");
        assert_eq!(format!("{aborted:?}"), "JoinError::Aborted");
        // 패닉이 아니므로 실린 값이 없고, 오류를 그대로 돌려받는다.
        let aborted = aborted.try_into_panic().unwrap_err();
        let converted = io::Error::other(aborted);
        assert_eq!(converted.to_string(), "task was aborted");
        let inner = converted.get_ref().unwrap();
        assert!(inner.downcast_ref::<JoinError>().unwrap().is_aborted());

        // `?`로 넘길 수 있다.
        async fn joined() -> Result<(), Box<dyn Error + Send + Sync>> {
            let handle = spawn(pending::<()>());
            handle.abort();
            handle.await?;
            Ok(())
        }
        assert_eq!(joined().await.unwrap_err().to_string(), "task was aborted");
    });
}

#[test]
fn panic_ends_only_that_task_and_reaches_its_handle() {
    // 기본 정책에서는 태스크의 패닉이 런타임을 멈추지 않으므로, 본 것을 테스트 스레드로 보내 거기서
    // 단언한다.
    let (report, reports) = mpsc::channel();
    let runtime = corgio_async::start(Builder::new().threads(1), move |_| {
        let report = report.clone();
        async move {
            // 패닉하기 전에 한 번 기다린 태스크와, 그 옆에서 도는 태스크.
            let dropped = Rc::new(Cell::new(false));
            let guard = Dropped(Rc::clone(&dropped));
            let panicking = spawn(async move {
                let _guard = guard;
                yield_now().await;
                panic!("boom");
            });
            let sibling = spawn(async {
                for _ in 0..3 {
                    sleep(Duration::from_millis(5)).await;
                }
                11
            });
            let outcome = match panicking.await {
                Err(error) if error.is_panic() => {
                    let shown = format!("{error} / {error:?}");
                    let payload = error.into_panic();
                    format!("{} ({shown})", message(&*payload))
                }
                other => format!("unexpected {other:?}"),
            };
            report.send(outcome).unwrap();
            report.send(dropped.get().to_string()).unwrap();
            // 손잡이를 버린 태스크의 패닉도 다른 태스크를 멈추지 않는다.
            drop(spawn(async { panic!("detached boom") }));
            report.send(format!("{:?}", sibling.await.ok())).unwrap();
            // 패닉 뒤에 만든 태스크도 돈다.
            report
                .send(format!("{:?}", spawn(async { 13 }).await.ok()))
                .unwrap();
        }
    })
    .unwrap();

    let next = || reports.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(next(), "boom (task panicked / JoinError::Panic(..))");
    // 패닉한 태스크의 future는 버려졌다.
    assert_eq!(next(), "true");
    assert_eq!(next(), "Some(11)");
    assert_eq!(next(), "Some(13)");
    // 런타임은 패닉으로 멈추지 않았다. 멈췄다면 join이 그 패닉을 다시 일으킨다.
    common::stop(runtime);
}

#[test]
fn panic_stops_the_runtime_under_the_stop_policy() {
    let (report, reports) = mpsc::channel::<()>();
    let builder = Builder::new().threads(2);
    let runtime = corgio_async::start_with(builder, stop_on_panic(), move |info| {
        let report = report.clone();
        async move {
            if info.thread() == 0 {
                yield_now().await;
                drop(spawn(async { panic!("boom") }));
            }
            // 패닉한 태스크가 아닌 태스크는 런타임이 멈출 때까지 기다리다가 버려진다.
            let _guard = report;
            pending::<()>().await;
        }
    })
    .unwrap();

    // 한 스레드의 태스크가 패닉하면 런타임 전체가 멈추고, join이 그 패닉을 다시 일으킨다.
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    let payload = joined.expect_err("join returned although a task panicked");
    assert_eq!(message(&*payload), "boom");
    // 두 스레드의 첫 태스크가 모두 버려졌다(보내는 쪽 끝이 다 닫혔다).
    assert!(reports.recv_timeout(TIMEOUT).is_err());
}

#[test]
fn stop_policy_reports_the_first_panic_although_dropping_other_tasks_panics_too() {
    let runtime = corgio_async::start_with(Builder::new().threads(1), stop_on_panic(), |_| async {
        // 버려질 때 패닉하는 값을 쥔 태스크 둘이 기다리고 있다.
        for _ in 0..2 {
            drop(spawn(async {
                let _guard = PanicOnDrop("panic while dropped");
                pending::<()>().await;
            }));
        }
        yield_now().await;
        // 이 태스크가 패닉하면 런타임이 멈추면서 위의 두 태스크가 버려진다. 그 패닉들이 패닉이 퍼지는
        // 도중에 일어나면 프로세스가 죽는다.
        panic!("first panic");
    })
    .unwrap();

    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    let payload = joined.expect_err("join returned although a task panicked");
    assert_eq!(message(&*payload), "first panic");
}

#[test]
fn stop_policy_reports_a_panic_of_a_task_dropped_when_the_runtime_stops() {
    let (ready, waiting) = mpsc::channel();
    let runtime = corgio_async::start_with(Builder::new().threads(1), stop_on_panic(), move |_| {
        let ready = ready.clone();
        async move {
            let _guard = PanicOnDrop("panic while dropped");
            ready.send(()).unwrap();
            pending::<()>().await;
        }
    })
    .unwrap();
    waiting.recv_timeout(TIMEOUT).unwrap();

    // 태스크는 패닉하지 않았다. 런타임을 멈추면 남은 태스크가 버려지고, 그때의 패닉이 join에 닿는다.
    runtime.stop();
    let joined = panic::catch_unwind(AssertUnwindSafe(|| runtime.join()));
    let payload = joined.expect_err("join returned although dropping a task panicked");
    assert_eq!(message(&*payload), "panic while dropped");
}

#[test]
fn isolated_panics_of_tasks_dropped_when_the_runtime_stops_stay_inside() {
    let (ready, waiting) = mpsc::channel();
    let runtime = corgio_async::start(Builder::new().threads(1), move |_| {
        // 버려질 때 패닉하는 값을 쥔 태스크 둘과, 버려졌음을 알리는 태스크 하나.
        for _ in 0..2 {
            drop(spawn(async {
                let _guard = PanicOnDrop("panic while dropped");
                pending::<()>().await;
            }));
        }
        let ready = ready.clone();
        async move {
            ready.send(()).unwrap();
            let _open = ready;
            pending::<()>().await;
        }
    })
    .unwrap();
    waiting.recv_timeout(TIMEOUT).unwrap();

    // 기본 정책에서는 태스크의 패닉이 런타임 밖으로 나가지 않는다. 멈출 때 버려지는 태스크의 패닉도
    // 그렇고, 하나가 패닉해도 나머지 태스크는 마저 버려진다.
    runtime.stop();
    runtime.join().unwrap();
    assert!(waiting.recv_timeout(TIMEOUT).is_err());
}

#[test]
fn spawning_outside_a_runtime_thread_panics() {
    let spawned = panic::catch_unwind(|| drop(spawn(async {})));
    assert!(spawned.is_err());
}
