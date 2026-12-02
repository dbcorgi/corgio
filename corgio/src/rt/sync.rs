//! 태스크 사이에 값을 보내는 채널.
//!
//! - [`channel`]: 스레드 사이에 보낸다(런타임의 스레드끼리, 런타임 밖의 스레드와). 보내는 쪽은 `Send`이고
//!   복제할 수 있다. 받는 쪽도 `Send`라서 어느 스레드에서 만들었든 받을 태스크로 옮겨 쓴다.
//! - [`local::channel`], [`local::oneshot`]: 같은 스레드의 태스크끼리 보낸다. 원자 연산도 잠금도 쓰지
//!   않고, 양쪽 모두 만든 스레드를 떠나지 못한다(`Send`가 아니다).
//!
//! 모든 채널은 한도가 없다. 받는 쪽이 따라가지 못하면 보낸 값이 쌓인다.
//!
//! 받는 쪽은 기다리는 태스크의 깨우개를 맡겨 두고 기다린다. 다른 스레드에서 보낸 값은 그 태스크의
//! 스레드에 메시지로 깨움을 보내므로([`Wakeup`](crate::rt::Wakeup)), 받는 태스크는 제 스레드에서 깬다.
//!
//! `recv`는 값 하나를 받을 때마다 태스크의 차례 예산([`Builder::turn_budget`](crate::Builder::turn_budget))에서 1을 깎고,
//! 예산이 0이면 다른 태스크에 차례를 넘긴다([`accept`](crate::rt::accept)와 같다). 그래서 값이 끊이지 않고
//! 와도 받는 태스크가 같은 스레드의 다른 태스크를 굶기지 않는다. 런타임의 태스크 밖에서 기다리면(다른
//! 실행기에서 `recv`를 기다리면) 예산은 없고 값을 바로 받는다.

use crate::rt::budget;
use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::{poll_fn, Future};
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};

/// 받는 쪽이 이미 버려져 값을 보내지 못했다. 보내려던 값을 돌려준다.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SendError<T>(pub T);

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendError").finish_non_exhaustive()
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the receiver was dropped")
    }
}

impl<T> Error for SendError<T> {}

/// 스레드 사이 채널의 양쪽이 함께 쓰는 상태.
struct State<T> {
    queue: VecDeque<T>,
    /// 기다리는 받는 태스크의 깨우개.
    waiter: Option<Waker>,
    /// 살아 있는 보내는 쪽의 수.
    senders: usize,
    /// 받는 쪽이 살아 있다.
    receiving: bool,
}

struct Shared<T> {
    state: Mutex<State<T>>,
}

impl<T> Shared<T> {
    // 잠근다. 잠근 채 패닉한 쪽이 있어도 상태는 언제나 온전하므로(고치는 도중에 패닉할 곳이 없다)
    // 그대로 쓴다.
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// 다른 스레드에서 보낼 수 있는 채널을 만든다. 한도가 없다.
///
/// 어느 스레드에서든 만들 수 있다. [`Sender`]와 [`Receiver`] 모두 다른 스레드로 옮길 수 있고, 런타임
/// 밖의 스레드에서도 쓸 수 있다. 보낸 값은 보낸 순서대로(보내는 쪽이 여럿이면
/// [`send`](Sender::send)가 잠금을 얻은 순서대로) 받는다.
///
/// ```
/// use corgio::Builder;
/// use corgio::rt::sync;
///
/// # fn main() -> std::io::Result<()> {
/// let (found, results) = std::sync::mpsc::channel();
/// let runtime = corgio::rt::start(Builder::new().threads(1), move |_thread| {
///     let found = found.clone();
///     async move {
///         let (sender, mut receiver) = sync::channel();
///         // 런타임 밖의 스레드가 보낸다.
///         std::thread::spawn(move || sender.send(7).unwrap());
///         found.send(receiver.recv().await).unwrap();
///     }
/// })?;
/// assert_eq!(results.recv().unwrap(), Some(7));
/// runtime.stop();
/// runtime.join()
/// # }
/// ```
pub fn channel<T: Send>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            queue: VecDeque::new(),
            waiter: None,
            senders: 1,
            receiving: true,
        }),
    });
    let sender = Sender {
        shared: Arc::clone(&shared),
    };
    let receiver = Receiver { shared };
    (sender, receiver)
}

/// [`channel`]의 보내는 쪽. 복제하면 보내는 쪽이 하나 더 생긴다.
pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Sender<T> {
    /// 값을 보낸다. 기다리지 않는다.
    ///
    /// # Errors
    ///
    /// 받는 쪽이 이미 버려졌으면 값을 담은 [`SendError`]를 돌려준다.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let waiter = {
            let mut state = self.shared.lock();
            if !state.receiving {
                return Err(SendError(value));
            }
            state.queue.push_back(value);
            state.waiter.take()
        };
        // 깨우는 일은 잠금 밖에서 한다. 다른 스레드의 깨우개는 메시지를 보낸다.
        if let Some(waiter) = waiter {
            waiter.wake();
        }
        Ok(())
    }
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Sender<T> {
        self.shared.lock().senders += 1;
        Sender {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let waiter = {
            let mut state = self.shared.lock();
            state.senders -= 1;
            if state.senders > 0 {
                return;
            }
            state.waiter.take()
        };
        // 마지막 보내는 쪽이다. 기다리던 받는 쪽이 끝(`None`)을 보게 깨운다.
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }
}

impl<T> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

/// [`channel`]의 받는 쪽. `Send`라서 다른 스레드의 태스크로 옮겨 받을 수 있다. 받는 쪽은 하나다
/// (복제할 수 없다).
pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Receiver<T> {
    /// 다음 값을 받는다. 값이 올 때까지 기다린다. 보내는 쪽이 모두 버려졌고 남은 값도 없으면 `None`이다.
    ///
    /// 취소에 안전하다. 끝나기 전에 버려진 future는 값을 꺼내지 않았으므로, 다음 `recv`가 그 값을
    /// 받는다.
    pub fn recv(&mut self) -> impl Future<Output = Option<T>> + '_ {
        poll_fn(|cx| {
            if budget::remaining() == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            let mut state = self.shared.lock();
            if let Some(value) = state.queue.pop_front() {
                budget::charge(1);
                return Poll::Ready(Some(value));
            }
            if state.senders == 0 {
                return Poll::Ready(None);
            }
            match &state.waiter {
                Some(waiter) if waiter.will_wake(cx.waker()) => {}
                _ => state.waiter = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        // 남은 값은 잠금 밖에서 버린다. 값의 drop이 같은 채널에 보내더라도 잠금이 겹치지 않는다.
        let queue = {
            let mut state = self.shared.lock();
            state.receiving = false;
            state.waiter = None;
            std::mem::take(&mut state.queue)
        };
        drop(queue);
    }
}

impl<T> fmt::Debug for Receiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").finish_non_exhaustive()
    }
}

/// 같은 스레드의 태스크끼리 쓰는 채널. 원자 연산도 잠금도 쓰지 않는다. 양쪽 모두 만든 스레드를 떠나지
/// 못한다(`Send`가 아니다).
pub mod local {
    use super::SendError;
    use crate::rt::budget;
    use crate::rt::task::park;
    use std::cell::{Cell, RefCell};
    use std::collections::VecDeque;
    use std::fmt;
    use std::future::{poll_fn, Future};
    use std::pin::Pin;
    use std::rc::Rc;
    use std::task::{Context, Poll, Waker};

    struct Shared<T> {
        queue: RefCell<VecDeque<T>>,
        waiter: Cell<Option<Waker>>,
        senders: Cell<usize>,
        receiving: Cell<bool>,
    }

    impl<T> Shared<T> {
        fn wake(&self) {
            if let Some(waiter) = self.waiter.take() {
                waiter.wake();
            }
        }
    }

    /// 같은 스레드에서 쓰는 채널을 만든다. 한도가 없다. 보낸 값은 보낸 순서대로 받는다.
    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let shared = Rc::new(Shared {
            queue: RefCell::new(VecDeque::new()),
            waiter: Cell::new(None),
            senders: Cell::new(1),
            receiving: Cell::new(true),
        });
        let sender = Sender {
            shared: Rc::clone(&shared),
        };
        (sender, Receiver { shared })
    }

    /// [`channel`]의 보내는 쪽. 복제하면 보내는 쪽이 하나 더 생긴다.
    pub struct Sender<T> {
        shared: Rc<Shared<T>>,
    }

    impl<T> Sender<T> {
        /// 값을 보낸다. 기다리지 않는다.
        ///
        /// # Errors
        ///
        /// 받는 쪽이 이미 버려졌으면 값을 담은 [`SendError`]를 돌려준다.
        pub fn send(&self, value: T) -> Result<(), SendError<T>> {
            if !self.shared.receiving.get() {
                return Err(SendError(value));
            }
            self.shared.queue.borrow_mut().push_back(value);
            self.shared.wake();
            Ok(())
        }
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Sender<T> {
            self.shared.senders.set(self.shared.senders.get() + 1);
            Sender {
                shared: Rc::clone(&self.shared),
            }
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let senders = self.shared.senders.get() - 1;
            self.shared.senders.set(senders);
            // 마지막 보내는 쪽이다. 기다리던 받는 쪽이 끝(`None`)을 보게 깨운다.
            if senders == 0 {
                self.shared.wake();
            }
        }
    }

    impl<T> fmt::Debug for Sender<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Sender").finish_non_exhaustive()
        }
    }

    /// [`channel`]의 받는 쪽.
    pub struct Receiver<T> {
        shared: Rc<Shared<T>>,
    }

    impl<T> Receiver<T> {
        /// 다음 값을 받는다. 값이 올 때까지 기다린다. 보내는 쪽이 모두 버려졌고 남은 값도 없으면
        /// `None`이다.
        ///
        /// 취소에 안전하다. 끝나기 전에 버려진 future는 값을 꺼내지 않았으므로, 다음 `recv`가 그 값을
        /// 받는다.
        pub fn recv(&mut self) -> impl Future<Output = Option<T>> + '_ {
            poll_fn(|cx| {
                if budget::remaining() == 0 {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                let shared = &self.shared;
                if let Some(value) = shared.queue.borrow_mut().pop_front() {
                    budget::charge(1);
                    return Poll::Ready(Some(value));
                }
                if shared.senders.get() == 0 {
                    return Poll::Ready(None);
                }
                park(&shared.waiter, cx.waker());
                Poll::Pending
            })
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            self.shared.receiving.set(false);
            self.shared.waiter.take();
            // 남은 값은 빌림 밖에서 버린다. 값의 drop이 같은 채널에 보내더라도 빌림이 겹치지 않는다.
            let queue = std::mem::take(&mut *self.shared.queue.borrow_mut());
            drop(queue);
        }
    }

    impl<T> fmt::Debug for Receiver<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Receiver").finish_non_exhaustive()
        }
    }

    /// 값 하나를 한 번 보내는 상태.
    struct Slot<T> {
        value: Cell<Option<T>>,
        waiter: Cell<Option<Waker>>,
        /// 보내는 쪽이 보냈거나 버려졌다.
        closed: Cell<bool>,
        receiving: Cell<bool>,
    }

    /// 값 하나를 한 번 보내는 채널을 만든다.
    ///
    /// 받는 쪽([`OneshotReceiver`])은 future다. 기다리면 보낸 값을 `Some`으로, 보내지 않고 보내는 쪽이
    /// 버려졌으면 `None`을 낸다.
    pub fn oneshot<T>() -> (OneshotSender<T>, OneshotReceiver<T>) {
        let slot = Rc::new(Slot {
            value: Cell::new(None),
            waiter: Cell::new(None),
            closed: Cell::new(false),
            receiving: Cell::new(true),
        });
        let sender = OneshotSender {
            slot: Rc::clone(&slot),
        };
        (sender, OneshotReceiver { slot })
    }

    /// [`oneshot`]의 보내는 쪽.
    pub struct OneshotSender<T> {
        slot: Rc<Slot<T>>,
    }

    impl<T> OneshotSender<T> {
        /// 값을 보낸다. 보내는 쪽은 이것으로 끝난다.
        ///
        /// # Errors
        ///
        /// 받는 쪽이 이미 버려졌으면 값을 담은 [`SendError`]를 돌려준다.
        pub fn send(self, value: T) -> Result<(), SendError<T>> {
            if !self.slot.receiving.get() {
                return Err(SendError(value));
            }
            self.slot.value.set(Some(value));
            // 깨우는 일은 drop이 한다.
            Ok(())
        }
    }

    impl<T> Drop for OneshotSender<T> {
        fn drop(&mut self) {
            self.slot.closed.set(true);
            if let Some(waiter) = self.slot.waiter.take() {
                waiter.wake();
            }
        }
    }

    impl<T> fmt::Debug for OneshotSender<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("OneshotSender").finish_non_exhaustive()
        }
    }

    /// [`oneshot`]의 받는 쪽. 기다리면 보낸 값을 `Some`으로, 보내지 않고 보내는 쪽이 버려졌으면
    /// `None`을 낸다. 값을 낸 뒤에 다시 poll하면 `None`이다.
    ///
    /// 취소에 안전하다. 기다리던 future를 버리지 않고 다시 기다리면 된다. 받는 쪽을 버리면 보낸 값도
    /// 버려진다.
    #[must_use = "futures do nothing unless awaited"]
    pub struct OneshotReceiver<T> {
        slot: Rc<Slot<T>>,
    }

    impl<T> Future for OneshotReceiver<T> {
        type Output = Option<T>;

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
            let slot = &self.slot;
            if let Some(value) = slot.value.take() {
                return Poll::Ready(Some(value));
            }
            if slot.closed.get() {
                return Poll::Ready(None);
            }
            park(&slot.waiter, cx.waker());
            Poll::Pending
        }
    }

    impl<T> Drop for OneshotReceiver<T> {
        fn drop(&mut self) {
            self.slot.receiving.set(false);
            self.slot.waiter.take();
            drop(self.slot.value.take());
        }
    }

    impl<T> fmt::Debug for OneshotReceiver<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("OneshotReceiver").finish_non_exhaustive()
        }
    }
}
