//! 스레드를 띄우고, 멈추고, 끝나기를 기다린다.

use crate::affinity;
use crate::builder::{Balance, Io};
use crate::completion;
use crate::completion::poll::run::Thread;
use crate::driver::{self, Driver, Seat};
use crate::handle::Handle;
use crate::handler::{Context, Handler};
use crate::listen::{self, Listener};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::panic;
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};

/// 런타임을 띄우는 데 쓰는, 검사를 마친 설정. 값은 모두 1 이상이고, `cpus`가 있으면 길이가 `threads`이고
/// 겹치는 CPU가 없다.
pub(crate) struct Config {
    pub(crate) threads: usize,
    pub(crate) event_capacity: usize,
    pub(crate) turn_budget: usize,
    pub(crate) listen: Vec<SocketAddr>,
    // 스레드마다 고정할 CPU. 고정하지 않으면 None.
    pub(crate) cpus: Option<Vec<usize>>,
    pub(crate) balance: Balance,
}

/// 돌고 있는 런타임. [`Builder::start`](crate::Builder::start)나
/// [`Builder::start_completion`](crate::Builder::start_completion)이 만든다.
///
/// 스레드 수는 시작할 때 정해지고 바뀌지 않는다. 값을 버리면 런타임을 멈추고 모든 스레드가 끝날 때까지
/// 기다린다.
pub struct Runtime<M> {
    handle: Handle<M>,
    threads: Vec<JoinHandle<io::Result<()>>>,
    local_addrs: Vec<SocketAddr>,
    cpus: Vec<Option<usize>>,
    io: Io,
}

// 스레드가 어떻게 끝나든(멈춤, Poll 오류, 핸들러 패닉) 런타임 전체를 멈춘다. 한 스레드만 죽고 나머지가
// 도는 상태로는 남지 않는다.
struct StopOnExit<M>(Handle<M>);

impl<M> Drop for StopOnExit<M> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// 스레드마다 자리(Poll, 메시지 큐)를 만들고, 그 창구를 모은 손잡이를 만든다.
fn seats<M>(threads: usize) -> io::Result<(Vec<Seat<M>>, Handle<M>)> {
    let mut seats = Vec::with_capacity(threads);
    let mut remotes = Vec::with_capacity(threads);
    for _ in 0..threads {
        let (seat, remote) = driver::seat()?;
        seats.push(seat);
        remotes.push(remote);
    }
    Ok((seats, Handle::new(remotes)))
}

/// 리슨 소켓을 묶어 맡을 스레드에 놓고(`listen`), 실제로 묶인 주소를 돌려준다.
fn bind<T>(
    addrs: Vec<SocketAddr>,
    loops: &mut [T],
    listen: impl Fn(&mut T, Listener) -> io::Result<()>,
) -> io::Result<Vec<SocketAddr>> {
    let mut local_addrs = Vec::with_capacity(addrs.len());
    for (index, addr) in addrs.into_iter().enumerate() {
        let listener = Listener::bind(index, addr)?;
        local_addrs.push(listener.local_addr()?);
        let home = listen::home(index, loops.len());
        listen(&mut loops[home], listener)?;
    }
    Ok(local_addrs)
}

impl<M: Send + 'static> Runtime<M> {
    pub(crate) fn start<H, F>(config: Config, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        // 실패할 수 있는 준비(Poll, waker, 리슨 소켓)는 스레드를 띄우기 전에 여기서 모두 끝낸다.
        let (seats, handle) = seats(config.threads)?;
        let mut drivers: Vec<Driver<M>> = seats
            .into_iter()
            .enumerate()
            .map(|(thread, seat)| {
                Driver::new(
                    seat,
                    handle.clone(),
                    thread,
                    config.event_capacity,
                    config.turn_budget,
                    config.balance == Balance::FewestSources,
                )
            })
            .collect();

        let local_addrs = bind(config.listen, &mut drivers, Driver::listen)?;

        // run을 runtime보다 먼저 만들어, 띄우기가 실패하면 runtime이 스레드를 모두 기다린 뒤에 이 스레드에서
        // factory를 버리게 한다.
        let run = Arc::new(move |driver: Driver<M>, cpu| driver.run(cpu, |cx| factory(cx)));
        // 여기서부터 실패하면 runtime이 버려지면서 이미 띄운 스레드를 멈추고 기다린다.
        let mut runtime = Runtime {
            handle,
            threads: Vec::with_capacity(config.threads),
            local_addrs,
            cpus: vec![None; config.threads],
            io: Io::Poll,
        };
        runtime.spawn(config.cpus.as_deref(), drivers, &run)?;
        Ok(runtime)
    }

    /// 완료 방식 핸들러로 띄운다. `io`는 고른 길이다(지금은 [`Io::Poll`]뿐이다).
    pub(crate) fn start_completion<H, F>(
        config: Config,
        io: Io,
        factory: F,
    ) -> io::Result<Runtime<M>>
    where
        H: completion::Handler<Message = M> + 'static,
        F: Fn(&mut completion::Context<'_, M>) -> H + Send + Sync + 'static,
    {
        // 실패할 수 있는 준비(Poll, waker, 리슨 소켓)는 스레드를 띄우기 전에 여기서 모두 끝낸다.
        let (seats, handle) = seats(config.threads)?;
        let mut loops: Vec<Thread<M>> = seats
            .into_iter()
            .enumerate()
            .map(|(thread, seat)| {
                Thread::new(
                    seat,
                    handle.clone(),
                    thread,
                    config.event_capacity,
                    config.balance == Balance::FewestSources,
                )
            })
            .collect();
        let local_addrs = bind(config.listen, &mut loops, Thread::listen)?;

        // run을 runtime보다 먼저 만들어, 띄우기가 실패하면 runtime이 스레드를 모두 기다린 뒤에 이 스레드에서
        // factory를 버리게 한다.
        let run = Arc::new(move |thread: Thread<M>, cpu| thread.run(cpu, |cx| factory(cx)));
        // 여기서부터 실패하면 runtime이 버려지면서 이미 띄운 스레드를 멈추고 기다린다.
        let mut runtime = Runtime {
            handle,
            threads: Vec::with_capacity(config.threads),
            local_addrs,
            cpus: vec![None; config.threads],
            io,
        };
        runtime.spawn(config.cpus.as_deref(), loops, &run)?;
        Ok(runtime)
    }

    /// `loops`의 값마다 스레드를 하나씩 띄워 그 값과 고정된 CPU로 `run`을 부른다. 스레드 번호는 `loops`의
    /// 순서이고, 스레드 이름은 `corgio-<번호>`다. `cpus`가 있으면 `run`을 부르기 전에 스레드를 `cpus[번호]`에
    /// 고정하고, 모든 스레드의 고정 결과를 받아 `cpus`에 적은 뒤에 돌아온다. 고정하지 못한 스레드는 표준
    /// 오류에 알린다. 스레드가 어떻게 끝나든 런타임 전체를 멈춘다.
    ///
    /// 스레드를 띄우지 못하면 그 오류를 돌려준다. 이미 띄운 스레드는 `threads`에 들어 있으므로, 런타임이
    /// 버려질 때 멈추고 기다린다.
    fn spawn<T, R>(&mut self, cpus: Option<&[usize]>, loops: Vec<T>, run: &Arc<R>) -> io::Result<()>
    where
        T: Send + 'static,
        R: Fn(T, Option<usize>) -> io::Result<()> + Send + Sync + 'static,
    {
        let threads = loops.len();
        // CPU에 고정할 때만 스레드마다 (스레드 번호, CPU, 고정 결과)를 알려 오는 길을 만든다.
        let reports = cpus.map(|_| mpsc::channel());
        for (thread, body) in loops.into_iter().enumerate() {
            let run = Arc::clone(run);
            let stop = StopOnExit(self.handle.clone());
            let pin = cpus
                .zip(reports.as_ref())
                .map(|(cpus, (report, _))| (cpus[thread], report.clone()));
            let spawned = thread::Builder::new()
                .name(format!("corgio-{thread}"))
                .spawn(move || {
                    let _stop = stop;
                    // 핸들러를 만들기 전에 고정해, 핸들러가 쓰는 메모리가 고정된 CPU에서 처음 닿게 한다.
                    let cpu = pin.and_then(|(cpu, report)| {
                        let result = affinity::pin_current_thread(cpu);
                        let pinned = result.is_ok();
                        // 받는 쪽은 spawn이 돌아올 때까지 살아 있고, 그 전에 실패하면 결과가 필요 없다.
                        let _ = report.send((thread, cpu, result));
                        pinned.then_some(cpu)
                    });
                    run(body, cpu)
                })?;
            self.threads.push(spawned);
        }
        if let Some((report, results)) = reports {
            // 스레드들이 보낸 뒤 각자의 보내는 쪽을 버리므로, 여기 것까지 버리면 모두 받은 뒤에 끝난다.
            drop(report);
            let mut failures = Vec::new();
            for (thread, cpu, result) in results {
                match result {
                    Ok(()) => self.cpus[thread] = Some(cpu),
                    Err(error) => failures.push((thread, cpu, error)),
                }
            }
            report_failures(failures, threads);
        }
        Ok(())
    }
}

// 고정하지 못한 스레드가 있으면 표준 오류에 한 줄로 알린다.
fn report_failures(mut failures: Vec<(usize, usize, io::Error)>, threads: usize) {
    if failures.is_empty() {
        return;
    }
    if failures
        .iter()
        .all(|(_, _, error)| error.kind() == io::ErrorKind::Unsupported)
    {
        eprintln!("corgio: threads are not pinned: CPU pinning is not supported on this OS");
        return;
    }
    failures.sort_unstable_by_key(|(thread, _, _)| *thread);
    let details: Vec<String> = failures
        .iter()
        .map(|(thread, cpu, error)| format!("thread {thread} -> cpu {cpu} ({error})"))
        .collect();
    eprintln!(
        "corgio: {} of {threads} threads are not pinned: {}",
        failures.len(),
        details.join(", ")
    );
}

impl<M> Runtime<M> {
    /// 스레드에 메시지를 보내고 런타임을 멈추는 손잡이. 복제해서 다른 스레드로 넘길 수 있다.
    pub fn handle(&self) -> &Handle<M> {
        &self.handle
    }

    /// 리슨 소켓이 실제로 묶인 주소. [`Builder::listen`](crate::Builder::listen)을 부른 순서대로다.
    /// 포트 0으로 묶었을 때 OS가 고른 포트를 여기서 안다.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// 스레드마다 고정된 CPU. 스레드 번호 순서다. 고정하지 않았거나 고정에 실패한 스레드는 `None`이다.
    /// CPU 번호를 매기는 법은 [`Placement`](crate::Placement)에 적혀 있다.
    pub fn cpus(&self) -> &[Option<usize>] {
        &self.cpus
    }

    /// 이 런타임이 도는 길. [`Builder::start`](crate::Builder::start)로 띄운 준비 방식 런타임은 언제나
    /// [`Io::Poll`]이다.
    pub fn io(&self) -> Io {
        self.io
    }

    /// 모든 스레드에 멈추라고 알린다. [`Handle::stop`]과 같다. 끝나기를 기다리려면 이어서
    /// [`join`](Runtime::join)을 부른다.
    pub fn stop(&self) {
        self.handle.stop();
    }

    /// 모든 스레드가 끝날 때까지 기다린다. 누군가 [`stop`](Runtime::stop)을 부르거나 스레드 하나가
    /// 오류나 패닉으로 끝나야 돌아온다.
    ///
    /// # Errors
    ///
    /// 스레드의 Poll이 오류로 끝났으면 그 오류(여럿이면 번호가 가장 작은 스레드의 것)를 돌려준다.
    ///
    /// # Panics
    ///
    /// 핸들러(또는 핸들러를 만드는 함수)가 패닉했으면, 모든 스레드가 끝난 뒤에 그 패닉을 다시 일으킨다.
    pub fn join(mut self) -> io::Result<()> {
        let mut result = Ok(());
        let mut panicked = None;
        for thread in std::mem::take(&mut self.threads) {
            match thread.join() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => result = result.and(Err(error)),
                Err(payload) => panicked = panicked.or(Some(payload)),
            }
        }
        if let Some(payload) = panicked {
            panic::resume_unwind(payload);
        }
        result
    }
}

impl<M> Drop for Runtime<M> {
    fn drop(&mut self) {
        self.handle.stop();
        for thread in self.threads.drain(..) {
            // 스레드의 결과는 join을 부른 쪽만 받는다. 여기서는 끝나기만 기다린다.
            let _ = thread.join();
        }
    }
}

impl<M> fmt::Debug for Runtime<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("handle", &self.handle)
            .field("local_addrs", &self.local_addrs)
            .field("cpus", &self.cpus)
            .field("io", &self.io)
            .finish_non_exhaustive()
    }
}
