//! 실행기: 스레드 하나의 태스크를 돌리는 [`corgio::Handler`].
//!
//! 스레드의 코드는 모두 핸들러 콜백 안에서 돈다. 실행기는 `corgio`가 전하는 것을 태스크의 깨움으로
//! 바꾼다: 맡겨진 연결은 수락을 기다리는 태스크를, 준비 이벤트는 그 방향을 기다리던 태스크를, 울린
//! 타이머는 자던 태스크를 깨운다. 깨워진 태스크는 그 그룹의 실행 큐에 들어가고, 실행기는 그룹마다
//! 하나씩 둔 소스 없는 자리([`corgio::Context::create_token`])에 차례를 요청해 그 차례에서 큐에 들어간
//! 태스크를 poll한다. 그래서 태스크가 도는 시간은 `corgio`가 그 그룹의 몫으로 셈한다.
//!
//! # 미룬 작업
//!
//! `corgio`의 [`Context`]는 콜백이 도는 동안만 빌려 쓰는 값이라 태스크가 쥐고 있을 수 없다. 그래서
//! 태스크가 하려는 일 가운데 `Context`가 필요한 것(소켓 등록과 해제, 타이머 걸기와 취소, 그룹 만들기,
//! 차례 요청)은 [`Op`]로 적어 두고, 실행기가 콜백마다 끝에서 적힌 순서대로 처리한다([`Executor::flush`]).
//! 스레드의 코드가 모두 콜백 안에서 돌므로, 적힌 작업은 스레드가 Poll로 돌아가기 전에 반드시 처리된다.

use crate::group::Group;
use crate::net::{AcceptQueue, Io};
use crate::slab::{Key, Slab};
use crate::task::{Entry, JoinError, Outcome, Task, TaskFuture, TaskWaker};
use crate::time::Timer;
use crate::{budget, PanicPolicy};
use corgio::mio::net::TcpStream;
use corgio::mio::Interest;
use corgio::{Context, Handle, Handler, Id, Ready, TimerId, MAX_SHARE};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{self, Poll, Wake, Waker};
use std::time::{Duration, Instant};

// 그룹을 만든 스레드에서 한 번의 차례에 태스크를 돌리는 시간의 상한. `corgio`가 그런 스레드에서
// 큐에 들어간 일을 한 번에 돌리는 시간(0.5밀리초, `corgio::Handler`의 "그룹과 몫")과 같은 값이다.
// `corgio`는 일 하나가 끝날 때마다 시간을 그룹에 매기고 다음 그룹을 고르는데, 실행기의 차례 하나가 그 일 하나다.
// 차례 하나에서 큐에 들어간 태스크를 다 돌리면 그 시간만큼 다른 그룹과 타이머, 메시지가 밀린다.
const SLICE: Duration = Duration::from_micros(500);

thread_local! {
    // 이 스레드의 실행기가 태스크와 함께 쓰는 상태. 실행기가 살아 있는 동안에만 있다.
    static CURRENT: RefCell<Option<Rc<Shared>>> = const { RefCell::new(None) };
}

// 실행기마다 다른 번호. waker가 지금 스레드가 제 주인 스레드인지 가리는 데 쓴다. 0은 쓰지 않는다
// (기본 그룹의 표시다).
static NEXT_EXECUTOR: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
thread_local! {
    /// 이 스레드의 실행기가 태스크를 poll한 횟수.
    pub(crate) static POLLS: Cell<usize> = const { Cell::new(0) };
    /// 이 스레드의 실행기가 준비 이벤트를 받은 횟수.
    pub(crate) static READY_CALLS: Cell<usize> = const { Cell::new(0) };
    /// 이 스레드의 실행기가 한 번의 차례에 poll한 태스크 수의 최댓값.
    pub(crate) static LARGEST_BATCH: Cell<usize> = const { Cell::new(0) };
}

/// 이 스레드의 실행기가 태스크와 함께 쓰는 상태.
///
/// # Panics
///
/// 런타임의 스레드가 아니면 패닉한다.
pub(crate) fn current() -> Rc<Shared> {
    try_current()
        .expect("corgio-async: not on a thread of a runtime started with corgio_async::start")
}

/// [`current`]와 같되, 실행기가 없으면(런타임 밖이거나 실행기가 이미 끝났으면) `None`이다.
pub(crate) fn try_current() -> Option<Rc<Shared>> {
    CURRENT
        .try_with(|current| current.borrow().clone())
        .ok()
        .flatten()
}

/// 지금 스레드가 `executor`번 실행기의 스레드면 태스크를 그 그룹의 실행 큐에 넣고 `true`를
/// 돌려준다. 아니면 아무 일도 하지 않고 `false`를 돌려준다.
pub(crate) fn schedule_local(executor: u64, group: u32, key: Key) -> bool {
    CURRENT
        .try_with(|current| match current.borrow().as_ref() {
            Some(shared) if shared.id == executor => {
                shared.schedule(group, key);
                true
            }
            _ => false,
        })
        .unwrap_or(false)
}

/// 다른 스레드에서 깨운 태스크를 주인 스레드에 알리는, 실행기끼리 주고받는 메시지.
///
/// [`start`](crate::start)가 돌려주는 [`corgio::Runtime`]의 메시지 타입이다. 값을 만드는 길은 이
/// 크레이트 밖에 없으므로, 사용자 코드가 [`Handle::send`]로 보낼 수 있는 메시지는 없다. 손잡이는
/// 런타임을 멈추는 데([`Handle::stop`]) 쓴다.
pub struct Wakeup(pub(crate) Key);

impl std::fmt::Debug for Wakeup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wakeup").finish_non_exhaustive()
    }
}

/// 태스크가 적어 두고 실행기가 콜백 끝에서 처리하는 작업.
pub(crate) enum Op {
    /// `index`번 그룹을 `corgio`에 만들고 그 그룹의 자리를 만든다.
    CreateGroup {
        index: u32,
        share: u32,
    },
    /// 그룹의 자리에 차례를 요청한다.
    Turn(u32),
    /// 소켓을 그룹에 등록한다.
    Register(Rc<Io>, u32),
    /// 소켓의 등록을 푼다. 이 작업이 버려지면서 소켓이 닫힌다.
    Deregister(Rc<Io>),
    /// 등록된 소켓의 준비 이벤트를 다시 받게 한다(같은 방향으로 다시 등록한다).
    Rearm(Rc<Io>),
    SetTimer(Rc<Timer>, Instant),
    CancelTimer(Rc<Timer>),
}

/// 그룹 하나의 실행 큐.
struct Queue {
    /// 깨워져 poll을 기다리는 태스크의 번호. 그사이 끝난 태스크의 번호도 남아 있을 수 있고, 꺼낼 때
    /// 걸러진다.
    tasks: VecDeque<Key>,
    /// 이 그룹의 자리에 차례를 요청해 두었다(또는 요청하는 작업을 적어 두었다).
    asked: bool,
    /// `corgio`의 그룹과, 그 그룹에 둔 자리. 그룹을 만드는 작업이 처리되면 생긴다.
    live: Option<(corgio::Group, Id)>,
}

impl Queue {
    fn new() -> Queue {
        Queue {
            tasks: VecDeque::new(),
            asked: false,
            live: None,
        }
    }
}

/// `corgio`가 준 번호([`Id`])의 자리에 있는 것.
enum Source {
    Vacant,
    Socket(Rc<Io>),
    /// 그룹의 자리. 담긴 값은 그룹의 번호다.
    Token(u32),
}

pub(crate) struct Shared {
    id: u64,
    thread: usize,
    turn_budget: usize,
    policy: PanicPolicy,
    remote: Handle<Wakeup>,
    tasks: RefCell<Slab<Entry>>,
    /// 그룹별 실행 큐. 0번은 기본 그룹이다.
    queues: RefCell<Vec<Queue>>,
    /// 지금 도는 태스크의 그룹. 태스크 밖에서는 기본 그룹이다.
    group: Cell<u32>,
    ops: RefCell<Vec<Op>>,
    /// `Id::slot()`으로 찾는, 등록된 소켓과 그룹의 자리.
    sources: RefCell<Vec<Source>>,
    timers: RefCell<Slab<Rc<Timer>>>,
    /// 리슨 소켓 번호별로, 맡겨졌지만 아직 수락하지 않은 연결.
    accepts: RefCell<BTreeMap<usize, AcceptQueue>>,
}

impl Shared {
    /// 작업을 적어 둔다. 지금 도는 콜백이 끝날 때 처리된다.
    pub(crate) fn defer(&self, op: Op) {
        self.ops.borrow_mut().push(op);
    }

    /// 지금 도는 태스크의 그룹.
    pub(crate) fn current_group(&self) -> u32 {
        self.group.get()
    }

    /// 사용자가 준 그룹을 이 스레드의 그룹 번호로 바꾼다.
    ///
    /// # Panics
    ///
    /// 다른 스레드에서 만든 그룹이면 패닉한다.
    pub(crate) fn group_index(&self, group: Group) -> u32 {
        assert!(
            group.executor == 0 || group.executor == self.id,
            "corgio-async: the group was created on another thread; create one on every thread"
        );
        group.index
    }

    pub(crate) fn create_group(&self, share: u32) -> io::Result<Group> {
        // `corgio`에 그룹을 만드는 일은 콜백 끝으로 미루므로, 그때 실패하지 않도록 범위를 여기서 본다.
        if !(1..=MAX_SHARE).contains(&share) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("share must be between 1 and {MAX_SHARE}"),
            ));
        }
        let mut queues = self.queues.borrow_mut();
        let index = u32::try_from(queues.len()).expect("too many groups");
        queues.push(Queue::new());
        drop(queues);
        self.defer(Op::CreateGroup { index, share });
        Ok(Group {
            index,
            executor: self.id,
        })
    }

    /// 태스크를 표에 넣고 `group`의 실행 큐에 넣는다.
    pub(crate) fn spawn(&self, group: u32, future: TaskFuture, join: Rc<dyn Outcome>) -> Key {
        let mut tasks = self.tasks.borrow_mut();
        // waker에 번호가 들어가므로 자리를 먼저 잡는다.
        let key = tasks.insert(Entry {
            task: None,
            group,
            aborted: false,
        });
        let wake = Arc::new(TaskWaker::new(
            key,
            group,
            self.id,
            self.thread,
            self.remote.clone(),
        ));
        let waker = Waker::from(Arc::clone(&wake));
        // 새 태스크는 이 호출 안에서 돌지 않고 큐에 들어간다. 큐에 넣는 일은 태스크 표를 만지지 않는다.
        wake.wake_by_ref();
        let entry = tasks.get_mut(key).expect("just inserted");
        entry.task = Some(Task {
            future,
            waker,
            wake,
            join,
        });
        key
    }

    /// 태스크에 중단 표시를 하고, 실행기가 그 태스크를 만지도록 깨운다.
    pub(crate) fn abort(&self, key: Key) {
        let waker = {
            let mut tasks = self.tasks.borrow_mut();
            let Some(entry) = tasks.get_mut(key) else {
                return;
            };
            entry.aborted = true;
            // 지금 돌고 있는 태스크면 그 poll이 돌아온 뒤에 실행기가 표시를 본다.
            entry.task.as_ref().map(|task| task.waker.clone())
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// 태스크를 `group`의 실행 큐에 넣고, 그 그룹의 차례를 아직 요청하지 않았으면 요청해 둔다.
    fn schedule(&self, group: u32, key: Key) {
        let mut queues = self.queues.borrow_mut();
        let queue = &mut queues[group as usize];
        queue.tasks.push_back(key);
        if !queue.asked {
            queue.asked = true;
            drop(queues);
            self.defer(Op::Turn(group));
        }
    }

    /// `listener`번 리슨 소켓에서 이 스레드에 맡겨진 다음 연결을 꺼낸다.
    pub(crate) fn poll_accept(
        &self,
        listener: usize,
        cx: &mut task::Context<'_>,
    ) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        self.accepts
            .borrow_mut()
            .entry(listener)
            .or_default()
            .poll_pop(cx)
    }

    // 맡겨진 연결이나 수락 오류를 그 리슨 소켓의 큐에 넣고 수락을 기다리는 태스크를 깨운다.
    fn accepted(&self, listener: usize, accepted: io::Result<(TcpStream, SocketAddr)>) {
        let waiter = self
            .accepts
            .borrow_mut()
            .entry(listener)
            .or_default()
            .push(accepted);
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    // `group`의 차례: 차례가 시작할 때 큐에 들어 있던 태스크를 한 번씩 poll한다. 도는 동안 깨워진
    // 태스크는 다음 차례로 넘어간다. 그룹을 만든 스레드에서는 [`SLICE`]가 지나면 큐에 태스크가 남아
    // 있어도 차례를 끝낸다. 남은 태스크가 있으면 차례를 다시 요청해 둔다.
    fn run(&self, group: u32) {
        let (mut left, grouped) = {
            let mut queues = self.queues.borrow_mut();
            let grouped = queues.len() > 1;
            let queue = &mut queues[group as usize];
            queue.asked = false;
            (queue.tasks.len(), grouped)
        };
        // 시계는 그룹을 만든 스레드에서만 읽는다(`corgio`도 그렇게 한다).
        let end = grouped.then(|| Instant::now() + SLICE);
        #[cfg(test)]
        let before = POLLS.get();
        self.group.set(group);
        while left > 0 {
            left -= 1;
            let next = self.queues.borrow_mut()[group as usize].tasks.pop_front();
            let Some(key) = next else {
                break;
            };
            self.run_task(key);
            if end.is_some_and(|end| Instant::now() >= end) {
                break;
            }
        }
        self.group.set(0);
        #[cfg(test)]
        LARGEST_BATCH.set(LARGEST_BATCH.get().max(POLLS.get() - before));

        let mut queues = self.queues.borrow_mut();
        let queue = &mut queues[group as usize];
        if !queue.tasks.is_empty() && !queue.asked {
            queue.asked = true;
            drop(queues);
            self.defer(Op::Turn(group));
        }
    }

    // 태스크 하나를 한 번 poll한다. 끝났거나 패닉했거나 중단 표시가 있으면 표에서 뺀다.
    //
    // 태스크는 표에서 꺼내 들고 poll한다. poll 안에서 태스크를 만들거나 중단할 수 있어야 하므로, 그동안
    // 표를 빌린 채로 두지 않는다.
    fn run_task(&self, key: Key) {
        let taken = {
            let mut tasks = self.tasks.borrow_mut();
            let Some(entry) = tasks.get_mut(key) else {
                // 큐에 들어간 뒤에 끝난 태스크의 번호다.
                return;
            };
            let Some(task) = entry.task.take() else {
                return;
            };
            if entry.aborted {
                tasks.remove(key);
                Err(task)
            } else {
                Ok(task)
            }
        };
        let mut task = match taken {
            Ok(task) => task,
            // poll되기 전에 중단됐다.
            Err(task) => return self.retire(task, JoinError::aborted()),
        };
        // 이 뒤로 온 깨움은 태스크를 다시 큐에 넣는다.
        task.wake.unqueue();
        budget::refill(self.turn_budget);
        #[cfg(test)]
        POLLS.set(POLLS.get() + 1);

        let mut cx = task::Context::from_waker(&task.waker);
        // 패닉은 어느 정책에서든 여기서 잡는다. 그 태스크를 표에서 빼고 future를 버린 뒤에, 정책에
        // 따라 `JoinHandle`에 알리거나 런타임을 멈춘다(`retire`).
        let polled = panic::catch_unwind(AssertUnwindSafe(|| task.future.as_mut().poll(&mut cx)));
        match polled {
            Ok(Poll::Pending) => {
                let mut tasks = self.tasks.borrow_mut();
                let entry = tasks.get_mut(key).expect("a running task keeps its slot");
                if entry.aborted {
                    // 도는 동안 중단 표시가 붙었다.
                    tasks.remove(key);
                    drop(tasks);
                    self.retire(task, JoinError::aborted());
                } else {
                    entry.task = Some(task);
                }
            }
            // 결과는 감싼 future가 이미 `JoinHandle` 쪽에 적었다.
            Ok(Poll::Ready(())) => {
                self.tasks.borrow_mut().remove(key);
            }
            Err(payload) => {
                self.tasks.borrow_mut().remove(key);
                self.retire(task, JoinError::panic(payload));
            }
        }
    }

    // 끝나지 못한 태스크의 future를 버리고 그 이유를 `JoinHandle` 쪽에 알린다. 패닉으로 끝났고 정책이
    // 멈춤이면 알리는 대신 런타임을 멈춘다.
    fn retire(&self, task: Task, error: JoinError) {
        let Task { future, join, .. } = task;
        // future를 버리는 동안의 패닉(사용자 타입의 Drop)도 그 태스크의 패닉으로 친다. poll에서 이미
        // 패닉했으면 그 패닉이 남는다.
        let error = match panic::catch_unwind(AssertUnwindSafe(move || drop(future))) {
            Err(payload) if !error.is_panic() => JoinError::panic(payload),
            _ => error,
        };
        match self.policy {
            PanicPolicy::Isolate => join.fail(error),
            PanicPolicy::Stop => match error.try_into_panic() {
                Ok(payload) => self.stop(payload),
                Err(aborted) => join.fail(aborted),
            },
        }
    }

    // 태스크의 패닉으로 런타임을 멈춘다: 남은 태스크를 모두 버린 뒤에 그 패닉을 다시 일으킨다. 패닉은
    // 이 콜백 밖으로 퍼져, 핸들러의 패닉과 똑같이 그 스레드를 끝내고 런타임을 멈춘다.
    //
    // 남은 태스크를 여기서 먼저 버리는 이유: 패닉이 퍼지는 도중에 버려지면, 그 가운데 하나의 Drop이
    // 패닉하는 순간 프로세스가 죽는다(패닉이 퍼지는 중의 패닉).
    fn stop(&self, payload: Box<dyn Any + Send>) -> ! {
        self.discard_tasks();
        panic::resume_unwind(payload)
    }

    // 남은 태스크를 모두 버린다. 태스크의 Drop이 패닉해도 나머지를 마저 버리고, 처음 패닉에 실린 값을
    // 돌려준다. 버려지는 태스크가 새 태스크를 만들 수 있으므로 표가 빌 때까지 되풀이한다.
    fn discard_tasks(&self) -> Option<Box<dyn Any + Send>> {
        let mut first = None;
        loop {
            let entries = self.tasks.borrow_mut().drain();
            if entries.is_empty() {
                return first;
            }
            for entry in entries {
                if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(move || drop(entry))) {
                    first.get_or_insert(payload);
                }
            }
        }
    }

    /// 걸려 있는 타이머의 수.
    #[cfg(test)]
    pub(crate) fn live_timers(&self) -> usize {
        self.timers.borrow().len()
    }

    /// 등록돼 있는 소켓의 수.
    #[cfg(test)]
    pub(crate) fn registered_sockets(&self) -> usize {
        let sources = self.sources.borrow();
        let sockets = sources
            .iter()
            .filter(|source| matches!(source, Source::Socket(_)));
        sockets.count()
    }

    // `id`의 자리에 `source`를 둔다.
    fn place(&self, id: Id, source: Source) {
        let mut sources = self.sources.borrow_mut();
        if sources.len() <= id.slot() {
            sources.resize_with(id.slot() + 1, || Source::Vacant);
        }
        sources[id.slot()] = source;
    }
}

/// 스레드 하나의 실행기.
pub(crate) struct Executor {
    shared: Rc<Shared>,
    // `flush`가 작업을 옮겨 담아 처리하는 버퍼. 할당을 다시 쓰려고 둔다.
    batch: Vec<Op>,
}

impl Executor {
    /// 이 스레드의 실행기를 만들고 `main`이 돌려준 future를 첫 태스크로 넣는다. `main`은 실행기가
    /// 준비된 뒤에 불리므로 그 안에서 태스크와 그룹을 만들 수 있다.
    pub(crate) fn new<F, Fut>(
        cx: &mut Context<'_, Wakeup>,
        policy: PanicPolicy,
        main: F,
    ) -> Executor
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ()> + 'static,
    {
        let shared = Rc::new(Shared {
            id: NEXT_EXECUTOR.fetch_add(1, Ordering::Relaxed),
            thread: cx.thread(),
            turn_budget: cx.turn_budget(),
            policy,
            remote: cx.handle().clone(),
            tasks: RefCell::new(Slab::new()),
            queues: RefCell::new(vec![Queue::new()]),
            group: Cell::new(0),
            ops: RefCell::new(Vec::new()),
            sources: RefCell::new(Vec::new()),
            timers: RefCell::new(Slab::new()),
            accepts: RefCell::new(BTreeMap::new()),
        });
        // 기본 그룹의 자리.
        let token = cx
            .create_token(corgio::Group::default())
            .expect("the default group is always live");
        shared.queues.borrow_mut()[0].live = Some((corgio::Group::default(), token));
        shared.place(token, Source::Token(0));
        CURRENT.with(|current| *current.borrow_mut() = Some(Rc::clone(&shared)));

        let mut executor = Executor {
            shared,
            batch: Vec::new(),
        };
        crate::spawn(main());
        executor.flush(cx);
        executor
    }

    // 적어 둔 작업을 적힌 순서대로 처리한다. 모든 콜백의 끝에서 부른다.
    //
    // 처리하는 동안 새 작업이 적힐 수 있다(등록에 실패해 태스크를 깨우면 차례 요청이 적힌다). 그래서
    // 큐를 통째로 옮겨 담아 처리하고, 빌 때까지 되풀이한다.
    fn flush(&mut self, cx: &mut Context<'_, Wakeup>) {
        loop {
            std::mem::swap(&mut self.batch, &mut *self.shared.ops.borrow_mut());
            if self.batch.is_empty() {
                return;
            }
            for op in self.batch.drain(..) {
                self.shared.apply(cx, op);
            }
        }
    }
}

impl Shared {
    fn apply(&self, cx: &mut Context<'_, Wakeup>, op: Op) {
        match op {
            Op::CreateGroup { index, share } => {
                let group = cx
                    .create_group(share)
                    .expect("the share was checked when the group was asked for");
                let token = cx.create_token(group).expect("the group was just created");
                self.queues.borrow_mut()[index as usize].live = Some((group, token));
                self.place(token, Source::Token(index));
            }
            Op::Turn(group) => cx.request_turn(self.live(group).1),
            Op::Register(io, group) => {
                let both = Interest::READABLE | Interest::WRITABLE;
                let registered =
                    cx.register_in(self.live(group).0, &mut *io.socket().borrow_mut(), both);
                match registered {
                    Ok(id) => {
                        io.registered(id);
                        self.place(id, Source::Socket(io));
                    }
                    Err(error) => io.failed(error),
                }
            }
            Op::Deregister(io) => {
                if let Some(id) = io.id() {
                    self.place(id, Source::Vacant);
                    // 등록이 해제되지 않았어도 할 수 있는 일이 없다. 소켓은 곧 닫히고, 닫히면 OS가
                    // Poll에서 뺀다.
                    let _ = cx.deregister(id, &mut *io.socket().borrow_mut());
                }
            }
            Op::Rearm(io) => {
                if let Some(id) = io.id() {
                    let both = Interest::READABLE | Interest::WRITABLE;
                    let rearmed = cx.reregister(id, &mut *io.socket().borrow_mut(), both);
                    if let Err(error) = rearmed {
                        // 이벤트를 더 받을 수 없는 소켓이다. 등록을 해제하고, 기다리는 쪽에 오류로 알린다.
                        self.place(id, Source::Vacant);
                        let _ = cx.deregister(id, &mut *io.socket().borrow_mut());
                        io.failed(error);
                    }
                }
            }
            Op::SetTimer(timer, deadline) => {
                let key = self.timers.borrow_mut().insert(Rc::clone(&timer));
                let id: TimerId = cx.set_timer(deadline, key.as_usize());
                timer.arm(key, id);
            }
            Op::CancelTimer(timer) => {
                if let Some((key, id)) = timer.disarm() {
                    self.timers.borrow_mut().remove(key);
                    cx.cancel_timer(id);
                }
            }
        }
    }

    // `group`번 그룹의 `corgio` 그룹과 자리. 그룹을 만드는 작업은 그 그룹을 쓰는 어느 작업보다 먼저
    // 적히므로, 여기서는 이미 만들어져 있다.
    fn live(&self, group: u32) -> (corgio::Group, Id) {
        self.queues.borrow()[group as usize]
            .live
            .expect("the group is created before anything uses it")
    }
}

impl Handler for Executor {
    type Message = Wakeup;

    fn accepted(
        &mut self,
        cx: &mut Context<'_, Wakeup>,
        listener: usize,
        stream: TcpStream,
        peer: SocketAddr,
    ) {
        self.shared.accepted(listener, Ok((stream, peer)));
        self.flush(cx);
    }

    fn accept_error(&mut self, cx: &mut Context<'_, Wakeup>, listener: usize, error: io::Error) {
        self.shared.accepted(listener, Err(error));
        self.flush(cx);
    }

    fn ready(&mut self, cx: &mut Context<'_, Wakeup>, id: Id, ready: Ready) {
        #[cfg(test)]
        READY_CALLS.set(READY_CALLS.get() + 1);
        // waker가 무엇을 하든 표를 빌린 채로 부르지 않도록 소켓을 먼저 꺼낸다.
        let io = match self.shared.sources.borrow().get(id.slot()) {
            Some(Source::Socket(io)) => Some(Rc::clone(io)),
            _ => None,
        };
        if let Some(io) = io {
            io.ready(ready);
        }
        self.flush(cx);
    }

    fn turn(&mut self, cx: &mut Context<'_, Wakeup>, id: Id) {
        let group = match self.shared.sources.borrow().get(id.slot()) {
            Some(Source::Token(group)) => Some(*group),
            _ => None,
        };
        if let Some(group) = group {
            self.shared.run(group);
        }
        self.flush(cx);
    }

    // 다른 스레드에서 깨운 태스크. 그사이 끝난 태스크면 번호가 맞지 않아 버려진다.
    fn message(&mut self, cx: &mut Context<'_, Wakeup>, wakeup: Wakeup) {
        let key = wakeup.0;
        let group = self
            .shared
            .tasks
            .borrow_mut()
            .get_mut(key)
            .map(|entry| entry.group);
        if let Some(group) = group {
            self.shared.schedule(group, key);
        }
        self.flush(cx);
    }

    fn timer(&mut self, cx: &mut Context<'_, Wakeup>, _timer: TimerId, data: usize) {
        let timer = self
            .shared
            .timers
            .borrow_mut()
            .remove(Key::from_usize(data));
        if let Some(timer) = timer {
            timer.fire();
        }
        self.flush(cx);
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        // 스레드의 표시를 지우는 일. 아래에서 무슨 일이 있어도(패닉을 다시 일으켜도) 하도록 값의
        // Drop에 둔다.
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                let current = CURRENT.try_with(|current| current.borrow_mut().take());
                drop(current);
            }
        }
        // 태스크를 버리는 동안에도 그 안의 값(소켓, 타이머, 손잡이)이 실행기를 찾을 수 있어야 하므로,
        // 태스크를 먼저 버리고 그 뒤에 스레드의 표시를 지운다.
        let _clear = Clear;
        let panicked = self.shared.discard_tasks();
        // 런타임이 멈추면서 버려지는 태스크의 Drop이 패닉했다. 격리 정책에서는 다른 태스크의 패닉과
        // 마찬가지로 런타임 밖으로 내보내지 않는다(패닉 훅이 이미 찍었다). 멈춤 정책에서는 처음
        // 패닉을 다시 일으켜 `Runtime::join`에 닿게 한다. 다만 스레드가 이미 다른 패닉으로 끝나는
        // 중이면 그 패닉이 닿아야 하므로 일으키지 않는다.
        if let (PanicPolicy::Stop, Some(payload)) = (self.shared.policy, panicked) {
            if !std::thread::panicking() {
                panic::resume_unwind(payload);
            }
        }
    }
}
