//! 채널: `sync::channel`, `sync::local::channel`, `sync::local::oneshot`.

mod common;

use common::{run, yield_now, TIMEOUT};
use corgio::Builder;
use corgio_async::sync::{self, local, SendError};
use corgio_async::{spawn, timeout};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[test]
fn local_channel_keeps_order_and_ends_when_the_last_sender_drops() {
    run(1, Builder::new(), |_| async {
        let (sender, mut receiver) = local::channel();
        spawn(async move {
            for i in 0..100 {
                sender.send(i).unwrap();
                // 받는 쪽이 기다리는 동안에도, 쌓여 있는 동안에도 보낸다.
                if i % 7 == 0 {
                    yield_now().await;
                }
            }
        });
        let mut received = Vec::new();
        while let Some(value) = receiver.recv().await {
            received.push(value);
        }
        assert_eq!(received, (0..100).collect::<Vec<_>>());
        // 끝난 뒤에도 `None`이다.
        assert_eq!(receiver.recv().await, None);
    });
}

#[test]
fn local_channel_with_many_senders_keeps_each_senders_order() {
    const SENDERS: usize = 10;
    const EACH: usize = 50;
    run(1, Builder::new(), |_| async {
        let (sender, mut receiver) = local::channel();
        for id in 0..SENDERS {
            let sender = sender.clone();
            spawn(async move {
                for i in 0..EACH {
                    sender.send((id, i)).unwrap();
                    yield_now().await;
                }
            });
        }
        drop(sender);
        let mut next = [0; SENDERS];
        while let Some((id, i)) = receiver.recv().await {
            assert_eq!(i, next[id]);
            next[id] += 1;
        }
        assert_eq!(next, [EACH; SENDERS]);
    });
}

#[test]
fn local_send_fails_once_the_receiver_is_dropped() {
    run(1, Builder::new(), |_| async {
        let (sender, receiver) = local::channel();
        sender.send(1).unwrap();
        drop(receiver);
        assert_eq!(sender.send(2), Err(SendError(2)));

        let (sender, receiver) = local::oneshot();
        drop(receiver);
        assert_eq!(sender.send(3), Err(SendError(3)));
    });
}

#[test]
fn oneshot_delivers_one_value_or_none_when_the_sender_drops() {
    run(1, Builder::new(), |_| async {
        let (sender, receiver) = local::oneshot();
        spawn(async move {
            yield_now().await;
            sender.send("done").unwrap();
        });
        assert_eq!(receiver.await, Some("done"));

        let (sender, receiver) = local::oneshot::<u32>();
        spawn(async move {
            yield_now().await;
            drop(sender);
        });
        assert_eq!(receiver.await, None);
    });
}

// 기다리다 버려진 `recv`는 값을 꺼내지 않는다. 그 뒤에 보낸 값은 다음 `recv`가 받는다.
#[test]
fn recv_is_cancel_safe() {
    run(1, Builder::new(), |_| async {
        let short = Duration::from_millis(20);
        let (sender, mut receiver) = local::channel();
        assert!(timeout(short, receiver.recv()).await.is_err());
        sender.send(1).unwrap();
        assert_eq!(receiver.recv().await, Some(1));

        let (sender, mut receiver) = sync::channel();
        assert!(timeout(short, receiver.recv()).await.is_err());
        sender.send(2).unwrap();
        assert_eq!(receiver.recv().await, Some(2));
    });
}

#[test]
fn channel_receives_from_a_plain_thread_in_order() {
    run(1, Builder::new(), |_| async {
        let (sender, mut receiver) = sync::channel();
        let feeder = thread::spawn(move || {
            for i in 0..1000 {
                sender.send(i).unwrap();
                // 받는 쪽이 비운 줄을 기다리는 때도 생기게 한다.
                if i % 100 == 0 {
                    thread::sleep(Duration::from_millis(1));
                }
            }
        });
        let mut received = Vec::new();
        while let Some(value) = timeout(TIMEOUT, receiver.recv()).await.unwrap() {
            received.push(value);
        }
        assert_eq!(received, (0..1000).collect::<Vec<_>>());
        feeder.join().unwrap();
    });
}

#[test]
fn channel_with_many_senders_on_plain_threads_ends_after_the_last_one() {
    const SENDERS: usize = 8;
    const EACH: usize = 500;
    run(1, Builder::new(), |_| async {
        let (sender, mut receiver) = sync::channel();
        let feeders: Vec<_> = (0..SENDERS)
            .map(|id| {
                let sender = sender.clone();
                thread::spawn(move || {
                    for i in 0..EACH {
                        sender.send((id, i)).unwrap();
                    }
                })
            })
            .collect();
        drop(sender);
        let mut next = [0; SENDERS];
        while let Some((id, i)) = timeout(TIMEOUT, receiver.recv()).await.unwrap() {
            assert_eq!(i, next[id]);
            next[id] += 1;
        }
        assert_eq!(next, [EACH; SENDERS]);
        for feeder in feeders {
            feeder.join().unwrap();
        }
    });
}

#[test]
fn channel_receives_from_another_runtime_thread() {
    // 채널은 런타임 밖(테스트 스레드)에서 만든다. 받는 쪽은 0번 스레드의 태스크로, 보내는 쪽은 1번
    // 스레드의 태스크로 옮긴다.
    let (sender, receiver) = sync::channel::<u32>();
    let parts = Arc::new((Mutex::new(Some(sender)), Mutex::new(Some(receiver))));
    run(2, Builder::new(), move |info| {
        let parts = Arc::clone(&parts);
        async move {
            if info.thread() == 0 {
                let mut receiver = parts.1.lock().unwrap().take().unwrap();
                let mut received = Vec::new();
                while let Some(value) = timeout(TIMEOUT, receiver.recv()).await.unwrap() {
                    received.push(value);
                }
                assert_eq!(received, (0..100).collect::<Vec<_>>());
            } else {
                let sender = parts.0.lock().unwrap().take().unwrap();
                for i in 0..100 {
                    sender.send(i).unwrap();
                    if i % 10 == 0 {
                        corgio_async::sleep(Duration::from_millis(1)).await;
                    }
                }
            }
        }
    });
}

// 런타임의 태스크 밖(여기서는 런타임이 없는 스레드의 작은 실행기)에서 기다리는 `recv`도 끝난다. 차례
// 예산은 태스크를 poll하는 동안에만 있다.
#[test]
fn recv_outside_a_runtime_task_finishes() {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Wake, Waker};

    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = pin!(future);
        loop {
            if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
                return value;
            }
            thread::park_timeout(TIMEOUT);
        }
    }

    let (sender, mut receiver) = sync::channel();
    let feeder = thread::spawn(move || {
        for i in 0..100 {
            sender.send(i).unwrap();
        }
    });
    let received = block_on(async {
        let mut received = Vec::new();
        while let Some(value) = receiver.recv().await {
            received.push(value);
        }
        received
    });
    assert_eq!(received, (0..100).collect::<Vec<_>>());
    feeder.join().unwrap();
}

#[test]
fn channel_send_fails_once_the_receiver_is_dropped() {
    run(1, Builder::new(), |_| async {
        let (sender, receiver) = sync::channel();
        sender.send(1).unwrap();
        drop(receiver);
        assert_eq!(sender.send(2), Err(SendError(2)));
        // 다른 스레드에서 보내도 같다.
        let sender = sender.clone();
        let error = thread::spawn(move || sender.send(3)).join().unwrap();
        assert_eq!(error, Err(SendError(3)));
    });
}

// 값이 쌓여 있어 `recv`가 기다리지 않아도, 차례 예산을 다 쓰면 같은 스레드의 다른 태스크에 차례를
// 넘긴다. 예산을 16으로 줄여 값 16개마다 넘기게 한다.
#[test]
fn busy_receiver_lets_other_tasks_run() {
    const VALUES: usize = 1000;
    run(1, Builder::new().turn_budget(16), |_| async {
        let (local_sender, mut local_receiver) = local::channel();
        let (sender, mut receiver) = sync::channel();
        for i in 0..VALUES {
            local_sender.send(i).unwrap();
            sender.send(i).unwrap();
        }
        for receiver_is_local in [true, false] {
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            spawn(async move { flag.set(true) });
            let mut received_before_it_ran = 0;
            for _ in 0..VALUES {
                let value = match receiver_is_local {
                    true => local_receiver.recv().await,
                    false => receiver.recv().await,
                };
                assert!(value.is_some());
                if !ran.get() {
                    received_before_it_ran += 1;
                }
            }
            assert!(ran.get());
            assert!(
                received_before_it_ran < VALUES,
                "the other task ran only after every value (local: {receiver_is_local})"
            );
        }
    });
}
