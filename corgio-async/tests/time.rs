//! 시간: `sleep`, `sleep_until`, `timeout`, `interval`.

mod common;

use common::{run, TIMEOUT};
use corgio::Builder;
use corgio_async::{interval, sleep, sleep_until, spawn, timeout, Elapsed};
use std::cell::RefCell;
use std::future::pending;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[test]
fn sleep_finishes_at_its_deadline_and_not_before() {
    run(1, Builder::new(), |_| async {
        let delay = Duration::from_millis(60);
        let started = Instant::now();
        sleep(delay).await;
        let elapsed = started.elapsed();
        assert!(elapsed >= delay, "woke after {elapsed:?}");
        // 스레드에 다른 일이 없으므로 기한에서 멀지 않게 깬다. 느린 CI를 감안해 넉넉히 본다.
        assert!(elapsed < Duration::from_secs(2), "woke after {elapsed:?}");

        let deadline = Instant::now() + delay;
        sleep_until(deadline).await;
        assert!(Instant::now() >= deadline);
    });
}

#[test]
fn sleep_with_a_past_deadline_is_ready_at_once() {
    run(1, Builder::new(), |_| async {
        let started = Instant::now();
        sleep(Duration::ZERO).await;
        sleep_until(started).await;
        sleep_until(started - Duration::from_millis(1)).await;
        assert!(started.elapsed() < Duration::from_secs(2));
    });
}

#[test]
fn sleep_too_long_to_represent_never_finishes() {
    run(1, Builder::new(), |_| async {
        // 패닉하지 않고, 끝나지 않는 future가 된다.
        let forever = sleep(Duration::MAX);
        assert_eq!(
            timeout(Duration::from_millis(30), forever).await,
            Err(Elapsed)
        );
    });
}

#[test]
fn sleeping_tasks_wake_in_deadline_order() {
    run(1, Builder::new(), |_| async {
        let order = Rc::new(RefCell::new(Vec::new()));
        // 건 순서와 기한의 순서가 다르다.
        let handles: Vec<_> = [90, 30, 60]
            .into_iter()
            .map(|millis| {
                let order = Rc::clone(&order);
                spawn(async move {
                    sleep(Duration::from_millis(millis)).await;
                    order.borrow_mut().push(millis);
                })
            })
            .collect();
        for handle in handles {
            timeout(TIMEOUT, handle).await.unwrap().unwrap();
        }
        assert_eq!(*order.borrow(), [30, 60, 90]);
    });
}

#[test]
fn timeout_returns_the_value_or_gives_up_at_the_deadline() {
    run(1, Builder::new(), |_| async {
        // 처음 poll에서 끝나는 future.
        assert_eq!(timeout(Duration::from_secs(60), async { 5 }).await, Ok(5));
        // 기한 안에 끝나는 future.
        let quick = async {
            sleep(Duration::from_millis(10)).await;
            7
        };
        assert_eq!(timeout(TIMEOUT, quick).await, Ok(7));

        // 끝나지 않는 future. 기한 전에는 포기하지 않는다.
        let limit = Duration::from_millis(50);
        let started = Instant::now();
        assert_eq!(timeout(limit, pending::<()>()).await, Err(Elapsed));
        assert!(started.elapsed() >= limit);

        // 기한이 0이어도 future를 먼저 본다.
        assert_eq!(timeout(Duration::ZERO, async { 9 }).await, Ok(9));
        assert_eq!(timeout(Duration::ZERO, pending::<()>()).await, Err(Elapsed));

        // 기한은 `timeout`을 부른 때부터 잰다. 기다리기 시작한 때부터가 아니다.
        let limited = timeout(Duration::from_millis(200), pending::<()>());
        sleep(Duration::from_millis(250)).await;
        let started = Instant::now();
        assert_eq!(limited.await, Err(Elapsed));
        assert!(started.elapsed() < Duration::from_millis(150));
    });
}

#[test]
fn many_short_timeouts_leave_the_thread_working() {
    run(1, Builder::new(), |_| async {
        // 타이머를 걸고 취소하기를 되풀이한다. 취소된 타이머가 뒤늦게 울려 엉뚱한 태스크를 깨우거나
        // 다음 타이머를 막으면 안 된다.
        for round in 0..200_u32 {
            let value = timeout(Duration::from_secs(60), async {
                if round % 2 == 0 {
                    sleep(Duration::from_micros(200)).await;
                }
                round
            })
            .await;
            assert_eq!(value, Ok(round));
        }
        let started = Instant::now();
        sleep(Duration::from_millis(20)).await;
        assert!(started.elapsed() >= Duration::from_millis(20));
    });
}

// Windows의 타이머는 눈금이 15.6밀리초쯤이라 깨는 시각은 넉넉히 본다. 느린 CI에서는 tick이 늦어 기한을
// 건너뛸 수 있으므로, 기한은 처음 기한에서 주기의 정수 배 자리에 있고 늘어나기만 하는지를 본다.
#[test]
fn interval_ticks_at_once_and_then_every_period() {
    run(1, Builder::new(), |_| async {
        let period = Duration::from_millis(40);
        let started = Instant::now();
        let mut ticks = interval(period);
        let first = ticks.tick().await;
        // 첫 tick은 기다리지 않는다. 느린 CI를 감안해 넉넉히 본다.
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(first <= Instant::now());
        let mut previous = first;
        for _ in 1..=4 {
            let deadline = ticks.tick().await;
            assert!(deadline > previous);
            assert_eq!((deadline - first).as_nanos() % period.as_nanos(), 0);
            // 기한 전에는 울리지 않는다.
            assert!(Instant::now() >= deadline);
            previous = deadline;
        }
        let elapsed = started.elapsed();
        assert!(elapsed >= period * 4, "four periods took {elapsed:?}");
        assert!(
            elapsed < Duration::from_secs(2),
            "four periods took {elapsed:?}"
        );
    });
}

// 기한에 늦으면 지난 기한 하나에 바로 울리고, 놓친 기한들은 건너뛴다.
#[test]
fn interval_skips_missed_ticks() {
    run(1, Builder::new(), |_| async {
        let period = Duration::from_millis(30);
        let mut ticks = interval(period);
        let first = ticks.tick().await;
        // 스레드를 붙들어 기한 셋을 놓치게 한다.
        std::thread::sleep(period * 3 + Duration::from_millis(10));
        let busy_end = Instant::now();

        let late = ticks.tick().await;
        assert_eq!(late, first + period);
        assert!(
            busy_end.elapsed() < Duration::from_secs(1),
            "a late tick waited"
        );
        let after_late = Instant::now();

        // 다음 기한은 처음 기한에서 주기의 정수 배 자리이고, 늦은 tick이 끝난 때보다 뒤인 가장 이른 것이다.
        let next = ticks.tick().await;
        let offset = (next - first).as_nanos();
        assert_eq!(offset % period.as_nanos(), 0);
        assert!(next > busy_end);
        assert!(next <= after_late + period);
    });
}

// 기다리다 버려진 `tick`은 기한을 넘기지 않는다.
#[test]
fn interval_tick_is_cancel_safe() {
    run(1, Builder::new(), |_| async {
        let period = Duration::from_millis(100);
        let mut ticks = interval(period);
        let first = ticks.tick().await;
        assert!(timeout(Duration::from_millis(10), ticks.tick())
            .await
            .is_err());
        assert_eq!(ticks.tick().await, first + period);
        assert!(timeout(TIMEOUT, ticks.tick()).await.is_ok());
    });
}

#[test]
#[should_panic(expected = "period must not be zero")]
fn interval_with_a_zero_period_panics() {
    let _ = interval(Duration::ZERO);
}

// 한 번 도는 데 주기보다 오래 걸리는 루프는 tick마다 늦는다. 늦은 tick은 차례를 넘기므로 같은 스레드의
// 다른 태스크가 그사이에 돈다.
#[test]
fn late_ticks_let_other_tasks_run() {
    const TICKS: usize = 100;
    run(1, Builder::new(), |_| async {
        let polls = Rc::new(RefCell::new(0_usize));
        let counted = Rc::clone(&polls);
        let other = spawn(async move {
            loop {
                *counted.borrow_mut() += 1;
                common::yield_now().await;
            }
        });
        let mut ticks = interval(Duration::from_millis(1));
        for _ in 0..TICKS {
            ticks.tick().await;
            // 주기의 두 배 동안 스레드를 붙든다.
            let busy = Instant::now();
            while busy.elapsed() < Duration::from_millis(2) {}
        }
        other.abort();
        let polls = *polls.borrow();
        // 첫 tick 말고는 모두 늦으므로 다른 태스크가 tick마다 한 번쯤 돈다. 느린 CI를 감안해 절반만 본다.
        assert!(polls >= TICKS / 2, "the other task ran {polls} times");
    });
}
