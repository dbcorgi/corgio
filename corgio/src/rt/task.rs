//! 태스크: 만들기([`spawn`], [`spawn_in`]), waker, 그리고 결과를 받는 [`JoinHandle`].
//!
//! 태스크의 future와 결과는 그것을 만든 스레드를 떠나지 않는다. 다른 스레드로 갈 수 있는 것은 waker
//! ([`TaskWaker`])뿐이고, 거기에는 태스크의 번호와 주인 스레드만 들어 있다.

use crate::rt::executor::{self, Shared, Wakeup};
use crate::rt::group::Group;
use crate::rt::slab::Key;
use crate::Handle;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

/// 태스크 표에 두는 future. 사용자의 future가 낸 값은 감싼 쪽이 받아 두므로 내는 값이 없다.
pub(crate) type TaskFuture = Pin<Box<dyn Future<Output = ()>>>;

/// 실행기가 태스크 표에 두는 태스크 하나.
pub(crate) struct Task {
    /// 사용자의 future를 감싼 것. 끝나면 결과를 [`JoinHandle`]과 함께 쓰는 상태에 적는다.
    pub(crate) future: TaskFuture,
    /// `wake`로 만든 waker. poll할 때마다 새로 만들지 않도록 여기 둔다.
    pub(crate) waker: Waker,
    pub(crate) wake: Arc<TaskWaker>,
    /// 결과를 받는 쪽. 태스크가 패닉하거나 중단됐을 때 실행기가 여기에 알린다.
    pub(crate) join: Rc<dyn Outcome>,
}

/// 태스크 표의 칸. 태스크가 도는 동안에는 `task`가 비어 있다(실행기가 꺼내 들고 poll한다).
pub(crate) struct Entry {
    pub(crate) task: Option<Task>,
    pub(crate) group: u32,
    /// [`JoinHandle::abort`]가 불렸다. 실행기가 다음에 이 태스크를 만질 때 future를 버린다.
    pub(crate) aborted: bool,
}

/// 태스크의 waker. `Arc`에 담겨 [`Waker`]가 되므로 어느 스레드로든 갈 수 있다.
pub(crate) struct TaskWaker {
    key: Key,
    group: u32,
    /// 주인 실행기의 번호와 그 실행기가 도는 스레드의 번호.
    executor: u64,
    thread: usize,
    /// 이미 깨워져 실행 큐에 들어 있거나 들어가는 중이다. 실행기가 poll 직전에 내린다. 그래서 깨움이
    /// 몇 번 겹쳐도 태스크는 큐에 한 번만 들어간다.
    queued: AtomicBool,
    remote: Handle<Wakeup>,
}

impl TaskWaker {
    pub(crate) fn new(
        key: Key,
        group: u32,
        executor: u64,
        thread: usize,
        remote: Handle<Wakeup>,
    ) -> TaskWaker {
        TaskWaker {
            key,
            group,
            executor,
            thread,
            queued: AtomicBool::new(false),
            remote,
        }
    }

    /// 실행기가 태스크를 poll하기 직전에 부른다. 이 뒤의 깨움은 태스크를 다시 큐에 넣는다.
    pub(crate) fn unqueue(&self) {
        self.queued.store(false, Ordering::Release);
    }
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        // 주인 스레드에서 깨우면 실행 큐에 바로 넣는다. 다른 스레드(다른 런타임의 스레드도 여기에
        // 든다)에서는 주인 스레드에 메시지로 보낸다. 주인 스레드가 이미 끝났으면 깨울 것도 없다.
        if !executor::schedule_local(self.executor, self.group, self.key) {
            let _ = self.remote.send(self.thread, Wakeup(self.key));
        }
    }
}

/// 기다리는 태스크의 waker를 `slot`에 맡긴다. 앞서 맡긴 waker가 다른 태스크의 것이면 대체한다.
///
/// 같은 태스크가 다시 기다리는 것이면(기다리던 future를 다시 poll한 경우) 맡겨 둔 waker를 그대로
/// 둔다. waker를 복제하고 버리는 데 드는 원자 연산을 아낀다.
pub(crate) fn park(slot: &Cell<Option<Waker>>, waker: &Waker) {
    let parked = match slot.take() {
        Some(parked) if parked.will_wake(waker) => parked,
        _ => waker.clone(),
    };
    slot.set(Some(parked));
}

/// 태스크가 값을 내지 못하고 끝난 이유: 패닉했거나([`is_panic`](JoinError::is_panic)),
/// [`JoinHandle::abort`]로 중단됐다([`is_aborted`](JoinError::is_aborted)).
///
/// `Send`이고 `Sync`인 [`Error`]라서 `?`로 다른 오류 타입(`Box<dyn Error + Send + Sync>`,
/// `std::io::Error::other`)에 실을 수 있다.
pub struct JoinError {
    cause: Cause,
}

enum Cause {
    // 패닉에 실린 값. 그 값은 `Sync`가 아닐 수 있으므로 잠금에 넣어 이 타입이 `Sync`가 되게 한다.
    // 값은 통째로 꺼낼 때만 만진다.
    Panic(Mutex<Box<dyn Any + Send + 'static>>),
    Aborted,
}

impl JoinError {
    /// 패닉한 태스크의 오류. `payload`는 패닉에 실린 값이다.
    pub(crate) fn panic(payload: Box<dyn Any + Send + 'static>) -> JoinError {
        JoinError {
            cause: Cause::Panic(Mutex::new(payload)),
        }
    }

    /// 중단된 태스크의 오류.
    pub(crate) fn aborted() -> JoinError {
        JoinError {
            cause: Cause::Aborted,
        }
    }

    /// 태스크가 패닉했는가.
    pub fn is_panic(&self) -> bool {
        matches!(self.cause, Cause::Panic(_))
    }

    /// 태스크가 [`JoinHandle::abort`]로 중단됐는가.
    pub fn is_aborted(&self) -> bool {
        matches!(self.cause, Cause::Aborted)
    }

    /// 패닉에 실린 값을 꺼낸다. [`std::panic::resume_unwind`]에 넘기면 그 패닉을 이어서 일으킨다.
    ///
    /// # Panics
    ///
    /// 태스크가 패닉한 것이 아니면([`is_panic`](JoinError::is_panic)이 `false`면) 패닉한다.
    pub fn into_panic(self) -> Box<dyn Any + Send + 'static> {
        self.try_into_panic()
            .expect("`JoinError` is not a panic; the task was aborted")
    }

    /// 태스크가 패닉했으면 패닉에 실린 값을 꺼낸다. 아니면 오류를 그대로 돌려준다.
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send + 'static>, JoinError> {
        match self.cause {
            // 잠금을 쥔 채 패닉할 코드가 없으므로 깨진 잠금은 나오지 않는다. 나오더라도 값은 그대로다.
            Cause::Panic(payload) => {
                Ok(payload.into_inner().unwrap_or_else(PoisonError::into_inner))
            }
            Cause::Aborted => Err(self),
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.cause {
            Cause::Panic(_) => f.write_str("JoinError::Panic(..)"),
            Cause::Aborted => f.write_str("JoinError::Aborted"),
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.cause {
            Cause::Panic(_) => f.write_str("task panicked"),
            Cause::Aborted => f.write_str("task was aborted"),
        }
    }
}

impl Error for JoinError {}

enum Stage<T> {
    /// 아직 돌고 있다. 결과를 기다리는 태스크의 waker가 있을 수 있다.
    Running(Option<Waker>),
    Finished(Result<T, JoinError>),
    /// [`JoinHandle`]이 결과를 가져갔다.
    Taken,
}

/// 태스크와 [`JoinHandle`]이 함께 쓰는 상태.
struct JoinState<T> {
    stage: RefCell<Stage<T>>,
    /// [`JoinHandle`]이 버려졌다. 결과를 받을 쪽이 없다.
    detached: Cell<bool>,
}

impl<T> JoinState<T> {
    // 결과를 적고 기다리던 태스크를 깨운다. 결과는 한 번만 적힌다.
    fn finish(&self, result: Result<T, JoinError>) {
        let waiter = {
            let mut stage = self.stage.borrow_mut();
            match &mut *stage {
                Stage::Running(waiter) => {
                    let waiter = waiter.take();
                    *stage = Stage::Finished(result);
                    waiter
                }
                _ => None,
            }
        };
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    // 태스크가 값을 내고 끝났다. 받을 쪽이 없으면 값을 여기서, 곧 그 태스크의 poll 안에서 버린다.
    fn complete(&self, value: T) {
        if !self.detached.get() {
            self.finish(Ok(value));
        }
    }
}

/// 실행기가 결과의 타입을 모르고도 태스크가 끝나지 못했음을 알리는 길.
pub(crate) trait Outcome {
    fn fail(&self, error: JoinError);
}

impl<T> Outcome for JoinState<T> {
    fn fail(&self, error: JoinError) {
        self.finish(Err(error));
    }
}

// 사용자의 future를 태스크 표에 둘 꼴로 감싸 `group`의 태스크로 넣고, 그 결과를 받을 손잡이를 만든다.
fn start<F>(shared: &Shared, group: u32, future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let state = Rc::new(JoinState {
        stage: RefCell::new(Stage::Running(None)),
        detached: Cell::new(false),
    });
    let done = Rc::clone(&state);
    let future = Box::pin(async move {
        let value = future.await;
        done.complete(value);
    });
    let key = shared.spawn(group, future, state.clone());
    JoinHandle { state, key }
}

/// 태스크를 만들어 지금 도는 태스크와 같은 그룹에 넣는다. 태스크 밖(스레드의 시작 함수 안)에서
/// 부르면 기본 그룹에 넣는다.
///
/// 태스크는 이 호출 안에서 돌지 않고 실행 큐에 들어간다. 만든 스레드에서만 돌고 다른 스레드로 옮겨지지
/// 않으므로 future는 `Send`가 아니어도 된다.
///
/// 돌려받은 [`JoinHandle`]을 버려도 태스크는 계속 돈다.
///
/// # Panics
///
/// 런타임의 스레드가 아닌 곳에서 부르면 패닉한다.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let shared = executor::current();
    start(&shared, shared.current_group(), future)
}

/// 태스크를 만들어 `group`에 넣는다. 그 밖에는 [`spawn`]과 같다.
///
/// 태스크가 도는 시간은 그 그룹의 몫으로 셈한다([`Group`]). 태스크가 처음으로 기다리게 된 소켓도 그
/// 그룹에 등록된다.
///
/// # Panics
///
/// 런타임의 스레드가 아닌 곳에서 부르거나, `group`이 다른 스레드에서 만든 그룹이면 패닉한다.
pub fn spawn_in<F>(group: Group, future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let shared = executor::current();
    start(&shared, shared.group_index(group), future)
}

/// 태스크의 결과를 받는 손잡이. [`spawn`]과 [`spawn_in`]이 돌려준다.
///
/// 기다리면(`.await`) 태스크가 낸 값을 `Ok`로 받는다. 태스크가 패닉했으면
/// 패닉을 담은 [`JoinError`]를, [`abort`](JoinHandle::abort)로 중단됐으면 중단을 알리는
/// [`JoinError`]를 받는다.
///
/// 버려도 태스크는 멈추지 않고 끝까지 돈다(tokio와 같다). 멈추려면 [`abort`](JoinHandle::abort)를
/// 부른다. 손잡이는 태스크를 만든 스레드를 떠나지 못한다(`Send`가 아니다).
pub struct JoinHandle<T> {
    state: Rc<JoinState<T>>,
    key: Key,
}

impl<T> JoinHandle<T> {
    /// 태스크를 중단한다. 실행기가 다음에 그 태스크를 만질 때 future를 버리고(그 안의 소켓과 타이머도
    /// 함께 버려진다), 이 손잡이는 중단을 알리는 [`JoinError`]([`JoinError::is_aborted`])를 받는다.
    ///
    /// 이 호출 안에서는 future가 버려지지 않는다. 이미 끝난 태스크에는 아무 일도 하지 않고, 손잡이는
    /// 그 태스크가 낸 결과를 그대로 받는다. 태스크가 지금 돌고 있으면(자기 자신을 중단하는 경우) 그
    /// poll이 돌아온 뒤에 버려지고, 그 poll에서 끝났으면 중단되지 않은 것이다.
    pub fn abort(&self) {
        if let Some(shared) = executor::try_current() {
            shared.abort(self.key);
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    /// # Panics
    ///
    /// 결과를 이미 받은 뒤에 다시 poll하면 패닉한다.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut stage = self.state.stage.borrow_mut();
        match std::mem::replace(&mut *stage, Stage::Taken) {
            Stage::Running(_) => {
                *stage = Stage::Running(Some(cx.waker().clone()));
                Poll::Pending
            }
            Stage::Finished(result) => Poll::Ready(result),
            Stage::Taken => panic!("JoinHandle polled after it returned the result"),
        }
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        self.state.detached.set(true);
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}
