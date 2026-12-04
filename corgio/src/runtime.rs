//! Starts threads, stops them, and waits for them to finish.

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

/// The validated configuration used to start the runtime. Every value is at least 1, and if `cpus` is set, its
/// length is `threads` and no CPU appears twice.
pub(crate) struct Config {
    pub(crate) threads: usize,
    pub(crate) event_capacity: usize,
    pub(crate) listen: Vec<SocketAddr>,
    // The CPU to pin each thread to. None if not pinning.
    pub(crate) cpus: Option<Vec<usize>>,
    pub(crate) balance: Balance,
    pub(crate) sizes: Sizes,
}

/// A running runtime. Created by [`Builder::start`](crate::Builder::start).
///
/// The thread count is set at start and does not change. Dropping the value stops the runtime and waits until
/// every thread finishes.
pub struct Runtime<M> {
    handle: Handle<M>,
    threads: Vec<JoinHandle<io::Result<()>>>,
    local_addrs: Vec<SocketAddr>,
    cpus: Vec<Option<usize>>,
    io: Io,
}

// However a thread ends (stop, a Poll error, a handler panic), it stops the whole runtime. The runtime never
// stays in a state where one thread has died and the rest keep running.
struct StopOnExit<M>(Handle<M>);

impl<M> Drop for StopOnExit<M> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Creates a seat (Poll, message queue) per thread, and a handle that gathers their endpoints.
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

/// Binds the listening sockets, places each on the thread that will own it (`listen`), and returns the addresses
/// actually bound.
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
    /// Starts threads with the handler. `io` is the chosen path ([`Io::Poll`] or [`Io::Uring`]).
    pub(crate) fn start<H, F>(config: Config, io: Io, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        if io == Io::Uring {
            return Runtime::start_uring(config, factory);
        }
        // Setup that can fail (Poll, waker, listening sockets) is all finished here before threads start.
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

        // run is created before runtime so that if starting fails, runtime waits for every thread and then
        // factory is dropped on this thread.
        let run = Arc::new(move |prepared: crate::poll::run::Prepared<M>, cpu| {
            prepared.run(cpu, |cx| factory(cx))
        });
        // The buffer pool is created inside the thread (so that thread touches it first).
        let setup = Arc::new(Thread::prepare);
        // From here on, a failure drops runtime, which stops the threads already started and waits for them.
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

    /// Starts threads on the io_uring path. Each thread's eventfd and listening sockets (SO_REUSEPORT) are created
    /// before the threads start, and the ring and buffer pool are created inside the thread after pinning
    /// (`SINGLE_ISSUER`: the thread that submits to a ring creates it).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    fn start_uring<H, F>(config: Config, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        use crate::uring;

        // Setup that can fail (eventfd, listening sockets) is all finished here before threads start.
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

        // run is created before runtime for the same reason as on the poll path.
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

    /// Starts one thread per value in `loops`. Thread numbers follow the order of `loops`, and thread names are
    /// `corgio-<number>`. If `cpus` is set, a thread first pins itself to `cpus[number]`, then calls `setup` with
    /// its value to do the in-thread setup (the ring and buffer pool on the io_uring path), reports the pinning
    /// and setup results, and waits for the start signal. This function receives every thread's report.
    ///
    /// - If every thread finished its setup, it writes the pinning results into `cpus` (threads that could not
    ///   be pinned are reported on standard error) and sends everyone the start signal. Each thread calls `run`
    ///   with its prepared value and pinned CPU.
    /// - If any thread failed its setup, it sends everyone the signal to finish and returns the error of the
    ///   failed thread with the lowest number.
    ///
    /// However a thread ends, it stops the whole runtime. If a thread cannot be started, returns that error.
    /// Threads already started are in `threads`, so they are stopped and waited for when the runtime is dropped.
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
        // The channel through which each thread reports (thread number, pinned CPU and its result, setup result).
        let (report, reports) = mpsc::channel::<Ready>();
        // The channels that send each thread its start signal. If dropped (starting failed), the thread ends
        // without creating a handler.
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
                    // Pins before creating the handler, so the memory the handler uses is first touched on the
                    // pinned CPU.
                    let pinned = pin.map(|cpu| (cpu, affinity::pin_current_thread(cpu)));
                    let cpu = pinned
                        .as_ref()
                        .and_then(|(cpu, result)| result.is_ok().then_some(*cpu));
                    let (prepared, ready) = match setup(body) {
                        Ok(prepared) => (Some(prepared), Ok(())),
                        Err(error) => (None, Err(error)),
                    };
                    // The receiver lives until spawn returns, and if it fails before then the result is not
                    // needed. The sender is dropped right after sending, so the receiver finishes after it has
                    // received every thread's report.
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
        // Each thread drops its sender after sending, so once this one is dropped too, receiving ends after
        // every report is in.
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
            // It is fine if the signal cannot be sent to a thread that ended without waiting for it (it panicked
            // during setup).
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

// The report a thread sends when it finishes its setup.
struct Ready {
    thread: usize,
    // The CPU it tried to pin to and the result. None if not pinning.
    pinned: Option<(usize, io::Result<()>)>,
    // The result of the in-thread setup.
    ready: io::Result<()>,
}

// If any thread could not be pinned, reports it on standard error in one line.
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
    /// A handle for sending messages to threads and stopping the runtime. It can be cloned and passed to other
    /// threads.
    pub fn handle(&self) -> &Handle<M> {
        &self.handle
    }

    /// The addresses the listening sockets are actually bound to, in the order
    /// [`Builder::listen`](crate::Builder::listen) was called. When bound to port 0, this tells the port the OS
    /// chose.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// The CPU each thread is pinned to, in thread number order. `None` for a thread that was not pinned or
    /// failed to pin. How CPUs are numbered is described in [`Placement`](crate::Placement).
    pub fn cpus(&self) -> &[Option<usize>] {
        &self.cpus
    }

    /// The path this runtime actually runs on ([`Io::Poll`] or [`Io::Uring`]). If started with [`Io::Auto`], it is
    /// the path chosen then.
    pub fn io(&self) -> Io {
        self.io
    }

    /// Tells every thread to stop. Same as [`Handle::stop`]. To wait for them to finish, call
    /// [`join`](Runtime::join) next.
    pub fn stop(&self) {
        self.handle.stop();
    }

    /// Waits until every thread finishes. It returns only after someone calls [`stop`](Runtime::stop) or a
    /// thread ends with an error or a panic.
    ///
    /// # Errors
    ///
    /// If a thread's loop ended with an error (Poll on the poll path; `io_uring_enter` or re-registering a receive
    /// buffer ring on the io_uring path), returns that error (if there are several, that of the thread with the
    /// lowest number).
    ///
    /// # Panics
    ///
    /// If a handler (or the function that creates handlers) panicked, it resumes that panic after every thread
    /// finishes.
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
            // Only the caller of join gets the threads' results. Here it only waits for them to finish.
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
