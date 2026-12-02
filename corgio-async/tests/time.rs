//! 시간: `sleep`, `sleep_until`, `timeout`.

mod common;

use common::{run, TIMEOUT};
use corgio::Builder;
use corgio_async::{sleep, sleep_until, spawn, timeout, Elapsed};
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
