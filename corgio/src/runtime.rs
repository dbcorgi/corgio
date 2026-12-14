//! Starts threads, stops them, and waits for them to finish.

use crate::affinity;
use crate::buf::Sizes;
use crate::builder::Balance;
use crate::handle::Handle;
use crate::handler::{Context, Handler};
use crate::poll::listen::{self, Listener};
use crate::poll::run::Thread;
use crate::poll::wait::{self, Seat};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{mpsc, Arc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// The validated configuration used to start the runtime. Every value is at least 1, and if `cpus` is set, its
/// length is `threads` and no CPU appears twice.
pub(crate) struct Config {
    pub(crate) threads: usize,
    pub(crate) event_capacity: usize,
    // Each listening socket's address and balance, in `Builder::listen` / `Builder::listen_with` call order.
    pub(crate) listen: Vec<(SocketAddr, Balance)>,
    // The `listen` backlog of every listening socket.
    pub(crate) backlog: i32,
    // The CPU to pin each thread to. None if not pinning.
    pub(crate) cpus: Option<Vec<usize>>,
    pub(crate) sizes: Sizes,
    pub(crate) read_policy: crate::ReadPolicy,
}

/// A running runtime. Created by [`Builder::start`](crate::Builder::start).
///
/// The thread count is set at start and does not change. Dropping the value stops the runtime and waits until
/// every thread finishes, each thread's file thread included. Dropping it without [`join`](Runtime::join) writes
/// one line to standard error for each thread whose loop ended with an error (`corgio: thread <number>:
/// <error>`). A panic is written only by the panic hook.
///
/// A file thread ends after the file call it is in. A call that does not return (the open of a FIFO with no
/// writer, a hung network file system) holds up the drop and [`join`](Runtime::join) until it does; use
/// [`join_timeout`](Runtime::join_timeout) to bound that wait.
///
/// A runtime can be dropped from one of its own threads, for example by a handler that owns the last reference
/// to it. A thread never waits for itself: such a drop stops the runtime and waits until the other threads
/// finish, and the calling thread ends when it returns into its loop. [`join`](Runtime::join) called from a
/// runtime thread cannot return nothing in that case, so it reports the call as an error instead.
pub struct Runtime<M> {
    handle: Handle<M>,
    threads: Vec<Loop>,
    local_addrs: Vec<SocketAddr>,
    cpus: Vec<Option<usize>>,
}

// A runtime thread: its handle, and the channel its outcome comes through. The thread sends the outcome when its
// body has ended (the handler, the file thread, and the sockets dropped, and the runtime stopped), before the
// thread's thread-local destructors run: those can run user code for any time, and a wait with a deadline must
// not be held up by them.
struct Loop {
    handle: JoinHandle<()>,
    outcome: mpsc::Receiver<thread::Result<io::Result<()>>>,
}

impl Loop {
    // Waits for the outcome and then for the thread to end, thread-local destructors included.
    fn join(self) -> thread::Result<io::Result<()>> {
        let outcome = self.outcome.recv();
        let joined = self.handle.join();
        match (outcome, joined) {
            (Ok(outcome), _) => outcome,
            // The thread ended without sending: it panicked after its body (in a destructor of the outcome's
            // path), and that panic is the outcome.
            (Err(_), Err(payload)) => Err(payload),
            (Err(_), Ok(())) => Ok(Ok(())),
        }
    }
}

// However a thread ends (stop, a Poll error, a handler panic), it stops the whole runtime. The runtime never
// stays in a state where one thread has died and the rest keep running.
pub(crate) struct StopOnExit<M>(pub(crate) Handle<M>);

impl<M> Drop for StopOnExit<M> {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Creates a seat (Poll, message queue) per thread, and a handle that gathers their endpoints. `listeners`,
/// `backlog`, and `count_sources` are what [`Handle::new`] takes.
fn seats<M>(
    threads: usize,
    listeners: usize,
    backlog: i32,
    count_sources: bool,
) -> io::Result<(Vec<Seat<M>>, Handle<M>)> {
    let mut seats = Vec::with_capacity(threads);
    let mut remotes = Vec::with_capacity(threads);
    for _ in 0..threads {
        let (seat, remote) = wait::seat()?;
        seats.push(seat);
        remotes.push(remote);
    }
    Ok((
        seats,
        Handle::new(remotes, listeners, backlog, count_sources),
    ))
}

/// Binds the listening sockets, places each on the thread that will own it (`listen`), and returns the addresses
/// actually bound.
fn bind<T>(
    addrs: Vec<(SocketAddr, Balance)>,
    backlog: i32,
    loops: &mut [T],
    listen: impl Fn(&mut T, Listener) -> io::Result<()>,
) -> io::Result<Vec<SocketAddr>> {
    let mut local_addrs = Vec::with_capacity(addrs.len());
    for (index, (addr, balance)) in addrs.into_iter().enumerate() {
        let listener = Listener::bind(index, addr, balance, backlog)?;
        local_addrs.push(listener.local_addr()?);
        let home = listen::home(index, loops.len());
        listen(&mut loops[home], listener)?;
    }
    Ok(local_addrs)
}

impl<M: Send + 'static> Runtime<M> {
    /// Starts threads with the handler.
    pub(crate) fn start<H, F>(config: Config, factory: F) -> io::Result<Runtime<M>>
    where
        H: Handler<Message = M> + 'static,
        F: Fn(&mut Context<'_, M>) -> H + Send + Sync + 'static,
    {
        // Sockets are counted only when a listening socket places by them.
        let count_sources = config
            .listen
            .iter()
            .any(|&(_, balance)| balance == Balance::FewestSources);
        // Setup that can fail (Poll, waker, listening sockets) is all finished here before threads start.
        let (seats, handle) = seats(
            config.threads,
            config.listen.len(),
            config.backlog,
            count_sources,
        )?;
        let mut loops: Vec<Thread<M>> = seats
            .into_iter()
            .enumerate()
            .map(|(thread, seat)| {
                Thread::new(
                    seat,
                    handle.clone(),
                    thread,
                    config.event_capacity,
                    count_sources,
                    config.sizes,
                    config.read_policy,
                )
            })
            .collect();
        let local_addrs = bind(config.listen, config.backlog, &mut loops, Thread::listen)?;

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
        };
        runtime.spawn(config.cpus.as_deref(), loops, &setup, &run)?;
        Ok(runtime)
    }

    /// Starts one thread per value in `loops`. Thread numbers follow the order of `loops`, and thread names are
    /// `corgio-<number>`. If `cpus` is set, a thread first pins itself to `cpus[number]`, then calls `setup` with
    /// its value to do the in-thread setup (the buffer pool), reports the pinning and setup results, and waits
    /// for the start signal. This function receives every thread's report.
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
            let (done, outcome) = mpsc::channel();
            let spawned = thread::Builder::new()
                .name(format!("corgio-{thread}"))
                .spawn(move || {
                    // The body's panic is caught and sent as the outcome, after `_stop` has stopped the runtime
                    // (it is dropped as the body returns or unwinds). The panic hook has written it already.
                    let ended = panic::catch_unwind(AssertUnwindSafe(move || {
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
                    }));
                    // Nobody may be waiting any more (the runtime was let go); the outcome is then not needed.
                    let _ = done.send(ended);
                })?;
            self.threads.push(Loop {
                handle: spawned,
                outcome,
            });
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
    /// [`Builder::listen`](crate::Builder::listen) and [`Builder::listen_with`](crate::Builder::listen_with)
    /// were called. When bound to port 0, this tells the port the OS chose. A socket opened with
    /// [`Handle::listen`] is not listed; `listen` returns its address.
    pub fn local_addrs(&self) -> &[SocketAddr] {
        &self.local_addrs
    }

    /// The CPU each thread is pinned to, in thread number order. `None` for a thread that was not pinned or
    /// failed to pin. How CPUs are numbered is described in [`Placement`](crate::Placement).
    pub fn cpus(&self) -> &[Option<usize>] {
        &self.cpus
    }

    /// Tells every thread to stop. Same as [`Handle::stop`]. To wait for them to finish, call
    /// [`join`](Runtime::join) next. To stop without cutting connections, call
    /// [`stop_listening`](Runtime::stop_listening) first and let the handlers finish their connections.
    pub fn stop(&self) {
        self.handle.stop();
    }

    /// Tells every thread to close the listening sockets it owns. Same as [`Handle::stop_listening`], which
    /// describes what happens to connections and the order for stopping without cutting them.
    pub fn stop_listening(&self) {
        self.handle.stop_listening();
    }

    /// Waits until every thread finishes, each thread's file thread included. It returns only after someone calls
    /// [`stop`](Runtime::stop), a thread ends with an error or a panic, or it is called from one of the runtime's
    /// own threads (below).
    ///
    /// A thread cannot wait for itself. If `join` is called from one of the runtime's threads (for example a
    /// handler that owns the runtime), it stops the runtime, waits for the other threads, and returns an error
    /// of kind `Other` saying so. The calling thread's own end is not waited for: it ends when the handler
    /// returns into its loop.
    ///
    /// # Errors
    ///
    /// If a thread's loop ended with an error (Poll), returns that error (if there are several, that of the
    /// thread with the lowest number). Without `join`, dropping the runtime writes each such error to standard
    /// error instead.
    ///
    /// If it was called from one of the runtime's threads, returns an error of kind `Other` instead (after
    /// stopping the runtime and waiting for the other threads).
    ///
    /// # Panics
    ///
    /// If a handler (or the function that creates handlers) panicked, it resumes that panic after every thread
    /// finishes.
    pub fn join(mut self) -> io::Result<()> {
        self.join_until(None)
    }

    /// Waits as [`join`](Runtime::join) does, but returns an error of kind `TimedOut` if not every thread has
    /// finished within `timeout`. The threads that did not finish are let go: they end on their own, and each
    /// thread's file thread still finishes the file call it is in before it ends. A file call that does not
    /// return (the open of a FIFO with no writer, a hung network file system) is what this is for.
    ///
    /// A thread counts as finished when its loop, its handler, and its file thread have ended. The thread-local
    /// destructors it runs after that (those of values the handler put in `thread_local!` statics) are not
    /// waited for, since they can take any time: the thread is let go to run them.
    ///
    /// While it waits, this does not stop the runtime, so call [`stop`](Runtime::stop) first to let the threads
    /// finish at all. On return the value is dropped, which stops it; a thread that did not finish ends on its own
    /// after seeing the stop. If a thread that did finish panicked, its panic is resumed as with `join`.
    ///
    /// # Errors
    ///
    /// `TimedOut` if a thread has not finished within `timeout`. Otherwise the errors are those of `join`, which
    /// also describes the error of a call from one of the runtime's own threads.
    pub fn join_timeout(mut self, timeout: Duration) -> io::Result<()> {
        // A timeout too large to add to the current time means no deadline, as with join.
        self.join_until(Instant::now().checked_add(timeout))
    }

    // The body of join and join_timeout. A thread still unfinished at `deadline` is let go: its handle is
    // dropped, which detaches it. With a deadline, a finished thread is let go too, to run its thread-local
    // destructors on its own.
    fn join_until(&mut self, deadline: Option<Instant>) -> io::Result<()> {
        let current = thread::current().id();
        let own = self
            .threads
            .iter()
            .any(|thread| thread.handle.thread().id() == current);
        let mut result = if own {
            // The caller is one of the threads this call would wait for. It is stopped like the others, but
            // it cannot be waited for, so the error says what this call left out.
            self.handle.stop();
            Err(io::Error::other(
                "Runtime::join was called from one of the runtime's own threads",
            ))
        } else {
            Ok(())
        };
        let mut panicked = None;
        let mut timed_out = false;
        for thread in std::mem::take(&mut self.threads) {
            // Dropping this thread's handle detaches it. It is the thread running this call, which ends when it
            // returns from the handler into its loop.
            if thread.handle.thread().id() == current {
                continue;
            }
            let outcome = match deadline {
                None => thread.join(),
                Some(deadline) => {
                    let wait = deadline.saturating_duration_since(Instant::now());
                    match thread.outcome.recv_timeout(wait) {
                        Ok(outcome) => outcome,
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            timed_out = true;
                            continue;
                        }
                        // The thread ended without sending: waiting for it returns at once.
                        Err(mpsc::RecvTimeoutError::Disconnected) => thread.join(),
                    }
                }
            };
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(error)) => result = result.and(Err(error)),
                Err(payload) => panicked = panicked.or(Some(payload)),
            }
        }
        if let Some(payload) = panicked {
            panic::resume_unwind(payload);
        }
        if timed_out {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "a runtime thread did not finish within the timeout",
            ));
        }
        result
    }
}

impl<M> Drop for Runtime<M> {
    fn drop(&mut self) {
        self.handle.stop();
        let current = thread::current().id();
        for (number, thread) in self.threads.drain(..).enumerate() {
            // A handler that owns the runtime drops it on a runtime thread. Waiting for that thread would never
            // return, so its handle is dropped instead, which detaches it: it ends when it returns into its loop.
            if thread.handle.thread().id() == current {
                continue;
            }
            // Nobody called join, so an error a thread's loop ended with is written here. A panic was already
            // written by the panic hook, and a thread that ended normally writes nothing.
            if let Ok(Err(error)) = thread.join() {
                eprintln!("corgio: thread {number}: {error}");
            }
        }
    }
}

impl<M> fmt::Debug for Runtime<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("handle", &self.handle)
            .field("local_addrs", &self.local_addrs)
            .field("cpus", &self.cpus)
            .finish_non_exhaustive()
    }
}
