//! 스레드를 띄우고, 멈추고, 끝나기를 기다린다.

use crate::affinity;
use crate::buf::Sizes;
use crate::builder::{Balance, Io};
use crate::handle::Handle;
use crate::handler::{Context, Handler};
use crate::listen::{self, Listener};
use crate::poll::run::Thread;
use crate::poll::wait::{self, Seat};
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
    pub(crate) listen: Vec<SocketAddr>,
    // 스레드마다 고정할 CPU. 고정하지 않으면 None.
    pub(crate) cpus: Option<Vec<usize>>,
    pub(crate) balance: Balance,
    pub(crate) sizes: Sizes,
}

/// 돌고 있는 런타임. [`Builder::start`](crate::Builder::start)가 만든다.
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
        let (seat, remote) = wait::seat()?;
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
    /// 핸들러로 스레드를 띄운다. `io`는 고른 길이다([`Io::Poll`]이나 [`Io::Uring`]).
    pub(crate) fn start<H, F>(config: Config, io: Io, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        if io == Io::Uring {
            return Runtime::start_uring(config, factory);
        }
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
                    config.sizes,
                )
            })
            .collect();
        let local_addrs = bind(config.listen, &mut loops, Thread::listen)?;

        // run을 runtime보다 먼저 만들어, 띄우기가 실패하면 runtime이 스레드를 모두 기다린 뒤에 이 스레드에서
        // factory를 버리게 한다.
        let run = Arc::new(move |prepared: crate::poll::run::Prepared<M>, cpu| {
            prepared.run(cpu, |cx| factory(cx))
        });
        // 버퍼 묶음은 스레드 안에서 만든다(그 스레드가 처음 닿게).
        let setup = Arc::new(Thread::prepare);
        // 여기서부터 실패하면 runtime이 버려지면서 이미 띄운 스레드를 멈추고 기다린다.
        let mut runtime = Runtime {
            handle,
            threads: Vec::with_capacity(config.threads),
            local_addrs,
            cpus: vec![None; config.threads],
            io,
        };
        runtime.spawn(config.cpus.as_deref(), loops, &setup, &run)?;
        Ok(runtime)
    }

    /// io_uring 길로 스레드를 띄운다. 스레드마다 eventfd와 리슨 소켓(SO_REUSEPORT)을 띄우기 전에 만들고, 링과
    /// 버퍼 묶음은 스레드 안에서 고정한 뒤에 만든다(`SINGLE_ISSUER`: 링에 제출하는 스레드가 링을 만든다).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    fn start_uring<H, F>(config: Config, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        use crate::uring;

        // 실패할 수 있는 준비(eventfd, 리슨 소켓)는 스레드를 띄우기 전에 여기서 모두 끝낸다.
        let mut doors = Vec::with_capacity(config.threads);
        let mut remotes = Vec::with_capacity(config.threads);
        for _ in 0..config.threads {
            let (door, remote) = uring::run::door()?;
            doors.push(door);
            remotes.push(remote);
        }
        let handle = Handle::new(remotes);
        let (listeners, local_addrs) = uring::listen::open(&config.listen, config.threads)?;
        let loops: Vec<uring::run::Thread<M>> = doors
            .into_iter()
            .zip(listeners)
            .enumerate()
            .map(|(thread, (door, listeners))| {
                uring::run::Thread::new(door, handle.clone(), thread, listeners, config.sizes)
            })
            .collect();

        // poll 길과 같은 까닭으로 run을 runtime보다 먼저 만든다.
        let run = Arc::new(move |prepared: uring::run::Prepared<M>, cpu| {
            prepared.run(cpu, |cx| factory(cx))
        });
        let setup = Arc::new(uring::run::Thread::prepare);
        let mut runtime = Runtime {
            handle,
            threads: Vec::with_capacity(config.threads),
            local_addrs,
            cpus: vec![None; config.threads],
            io: Io::Uring,
        };
        runtime.spawn(config.cpus.as_deref(), loops, &setup, &run)?;
        Ok(runtime)
    }

    /// `loops`의 값마다 스레드를 하나씩 띄운다. 스레드 번호는 `loops`의 순서이고, 스레드 이름은
    /// `corgio-<번호>`다. 스레드는 `cpus`가 있으면 먼저 `cpus[번호]`에 고정하고, 그 값으로 `setup`을 불러 스레드
    /// 안의 준비(io_uring 길의 링과 버퍼 묶음)를 하고, 고정 결과와 준비 결과를 알린 뒤 시작 신호를 기다린다.
    /// 이 함수는 모든 스레드의 알림을 받는다.
    ///
    /// - 모든 스레드가 준비를 마쳤으면 고정 결과를 `cpus`에 적고(고정하지 못한 스레드는 표준 오류에 알린다),
    ///   모두에게 시작 신호를 보낸다. 스레드는 준비한 값과 고정된 CPU로 `run`을 부른다.
    /// - 준비에 실패한 스레드가 있으면 모두에게 끝내라는 신호를 보내고, 번호가 가장 작은 스레드의 그 오류를
    ///   돌려준다.
    ///
    /// 스레드가 어떻게 끝나든 런타임 전체를 멈춘다. 스레드를 띄우지 못하면 그 오류를 돌려준다. 이미 띄운
    /// 스레드는 `threads`에 들어 있으므로, 런타임이 버려질 때 멈추고 기다린다.
    fn spawn<T, P, S, R>(
        &mut self,
        cpus: Option<&[usize]>,
        loops: Vec<T>,
        setup: &Arc<S>,
        run: &Arc<R>,
    ) -> io::Result<()>
    where
        T: Send + 'static,
        P: 'static,
        S: Fn(T) -> io::Result<P> + Send + Sync + 'static,
        R: Fn(P, Option<usize>) -> io::Result<()> + Send + Sync + 'static,
    {
        let threads = loops.len();
        // 스레드마다 (스레드 번호, 고정한 CPU와 그 결과, 준비 결과)를 알려 오는 길.
        let (report, reports) = mpsc::channel::<Ready>();
        // 스레드마다 시작 신호를 보내는 길. 버려지면(띄우기가 실패하면) 스레드는 핸들러를 만들지 않고 끝난다.
        let mut gos = Vec::with_capacity(threads);
        for (thread, body) in loops.into_iter().enumerate() {
            let (setup, run) = (Arc::clone(setup), Arc::clone(run));
            let stop = StopOnExit(self.handle.clone());
            let pin = cpus.map(|cpus| cpus[thread]);
            let report = report.clone();
            let (go, gone) = mpsc::channel::<bool>();
            let spawned = thread::Builder::new()
                .name(format!("corgio-{thread}"))
                .spawn(move || {
                    let _stop = stop;
                    // 핸들러를 만들기 전에 고정해, 핸들러가 쓰는 메모리가 고정된 CPU에서 처음 닿게 한다.
                    let pinned = pin.map(|cpu| (cpu, affinity::pin_current_thread(cpu)));
                    let cpu = pinned
                        .as_ref()
                        .and_then(|(cpu, result)| result.is_ok().then_some(*cpu));
                    let (prepared, ready) = match setup(body) {
                        Ok(prepared) => (Some(prepared), Ok(())),
                        Err(error) => (None, Err(error)),
                    };
                    // 받는 쪽은 spawn이 돌아올 때까지 살아 있고, 그 전에 실패하면 결과가 필요 없다. 보낸 뒤
                    // 보내는 쪽을 곧바로 버려, 받는 쪽이 모든 스레드의 알림을 받은 뒤에 끝나게 한다.
                    let _ = report.send(Ready {
                        thread,
                        pinned,
                        ready,
                    });
                    drop(report);
                    match (gone.recv(), prepared) {
                        (Ok(true), Some(prepared)) => run(prepared, cpu),
                        _ => Ok(()),
                    }
                })?;
            self.threads.push(spawned);
            gos.push(go);
        }
        // 스레드들이 보낸 뒤 각자의 보내는 쪽을 버리므로, 여기 것까지 버리면 모두 받은 뒤에 끝난다.
        drop(report);
        let mut failures = Vec::new();
        let mut unready: Option<(usize, io::Error)> = None;
        let mut reported = 0;
        for Ready {
            thread,
            pinned,
            ready,
        } in reports
        {
            reported += 1;
            match pinned {
                Some((cpu, Ok(()))) => self.cpus[thread] = Some(cpu),
                Some((cpu, Err(error))) => failures.push((thread, cpu, error)),
                None => {}
            }
            if let Err(error) = ready {
                if unready.as_ref().is_none_or(|(first, _)| thread < *first) {
                    unready = Some((thread, error));
                }
            }
        }
        if unready.is_none() && reported < threads {
            unready = Some((
                threads,
                io::Error::other("a runtime thread ended before it was ready"),
            ));
        }
        let go = unready.is_none();
        for sender in gos {
            // 신호를 기다리지 않고 끝난 스레드(준비하다 패닉)에는 보내지 못해도 된다.
            let _ = sender.send(go);
        }
        if let Some((_, error)) = unready {
            return Err(error);
        }
        if cpus.is_some() {
            report_failures(failures, threads);
        }
        Ok(())
    }
}

// 스레드 하나가 준비를 마치고 보내는 알림.
struct Ready {
    thread: usize,
    // 고정하려던 CPU와 그 결과. 고정하지 않으면 None.
    pinned: Option<(usize, io::Result<()>)>,
    // 스레드 안의 준비 결과.
    ready: io::Result<()>,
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

    /// 이 런타임이 실제로 도는 길([`Io::Poll`]이나 [`Io::Uring`]). [`Io::Auto`]로 띄웠으면 그때 고른 길이다.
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
    /// 스레드의 루프가 오류로 끝났으면(poll 길은 Poll, io_uring 길은 `io_uring_enter`나 받기 묶음 다시 등록) 그
    /// 오류(여럿이면 번호가 가장 작은 스레드의 것)를 돌려준다.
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
