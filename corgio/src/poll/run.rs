//! The event loop. Each thread uses its own Poll alone.
//!
//! One round goes like this: get a batch of events from Poll (without waiting if completions to deliver, sockets
//! to read, receives waiting while buffers are free, a requested turn, messages, file results, or connections to
//! accept remain), check the run state (end on stop; close the listening sockets once on a request to stop
//! listening), fire due timers, mark sockets from the events to move pending requests forward, accept on the
//! listening sockets while there is room for their completions, take messages up to the limit, turn file results
//! into completions while there is room for them (and a few after a round that turned none), read the receives
//! waiting for buffers first and then each socket with a receive armed at most once, delivering the
//! completions that wait after each read that filled its buffers and at the end, up to the limit, and then call
//! `after_completions` if anything was delivered to the handler in that round.
//!
//! Waiting and the message limit come from `wait` (`wait::wait`, `wait::poll_timeout`, `INBOX_BATCH`). The run
//! state is loaded once per round, only right after returning from Poll.
//!
//! When the buffer pool wants the clock to release unused memory (`Pool::release_deadline`), the clock is read
//! at the same place as when there are timers, and the wait is shortened to that time. Otherwise the clock is
//! not read for the loop itself. Adaptive reads, a new buffer wait and optional profiling use independent
//! clock reads. Test builds log the time of every return from Poll.

use crate::buf::{Buffers, Sizes};
use crate::file::Files;
use crate::handle::{Handle, Mail, NOT_LISTENING, RUNNING, STOPPED};
use crate::handler::{Context, Handler};
use crate::loop_stats::LoopMeter;
use crate::poll::listen::{self, Accept, Listener, ACCEPT_BATCH, ACCEPT_RETRY_DELAY};
use crate::poll::pool::Pool;
use crate::poll::socks::Socks;
use crate::poll::wait::{self, Seat, INBOX_BATCH, WAKER};
use crate::release;
use crate::runtime::StopOnExit;
use crate::timers::{Owner, TimerId, Timers};
use mio::net::TcpStream;
use mio::{Events, Token};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::mpsc::Receiver;
use std::time::Instant;

// The limit on completions delivered in one round. Beyond it, the rest are delivered in the next round without
// waiting.
pub(crate) const COMPLETION_BATCH: usize = 256;

// Accepting stops for the round once it has made this many completions itself: half a round's worth.
const ACCEPT_ROOM: usize = COMPLETION_BATCH / 2;

#[cfg(test)]
thread_local! {
    /// How many times this thread's completion poll loop returned from Poll. Tests check that it does not spin.
    pub(crate) static POLL_WAKEUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The last returns from Poll on this thread, oldest first ([`Wake`]). The checks that an idle thread does
    /// not wake print them when they fail, to say why the thread woke.
    pub(crate) static POLL_LOG: std::cell::RefCell<std::collections::VecDeque<Wake>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
    /// For each read on this thread, (buffers taken out to fill, bytes read, or 0 if blocked or an error). Tests
    /// check that several buffers are filled after a full read.
    pub(crate) static READS: std::cell::RefCell<Vec<(usize, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// Changes to the next writes on this thread, in order (`Socks::write`).
    pub(crate) static WRITE_FAULTS: std::cell::RefCell<std::collections::VecDeque<Option<usize>>> =
        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
}

/// One return from Poll, for [`POLL_LOG`].
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct Wake {
    /// When Poll returned.
    at: Instant,
    /// The timeout Poll was given.
    timeout: Option<std::time::Duration>,
    /// How many events Poll returned.
    events: usize,
    /// The first events: the token, whether it is readable, and whether it is writable.
    first: [(usize, bool, bool); 4],
}

/// Puts one return from Poll into [`POLL_LOG`], keeping the last 16.
#[cfg(test)]
fn log_wake(timeout: Option<std::time::Duration>, events: &Events) {
    let mut first = [(0, false, false); 4];
    for (slot, event) in first.iter_mut().zip(events.iter()) {
        *slot = (event.token().0, event.is_readable(), event.is_writable());
    }
    POLL_LOG.with(|log| {
        let mut log = log.borrow_mut();
        if log.len() == 16 {
            log.pop_front();
        }
        log.push_back(Wake {
            at: Instant::now(),
            timeout,
            events: events.iter().count(),
            first,
        });
    });
}

/// The returns from Poll in [`POLL_LOG`] as text: for each, how long ago it was, the timeout, and the events
/// (`w` is the waker, `l<number>` a listening socket, the others a socket's token; `r` readable, `w` writable).
#[cfg(test)]
pub(crate) fn wake_log() -> String {
    let now = Instant::now();
    POLL_LOG.with(|log| {
        log.borrow()
            .iter()
            .map(|wake| {
                let events: Vec<String> = wake.first[..wake.events.min(4)]
                    .iter()
                    .map(|&(token, readable, writable)| {
                        let name = if Token(token) == WAKER {
                            "w".to_string()
                        } else if let Some(number) = listener_number(Token(token)) {
                            format!("l{number}")
                        } else {
                            format!("{token:#x}")
                        };
                        let (r, w) = (
                            if readable { "r" } else { "" },
                            if writable { "w" } else { "" },
                        );
                        format!("{name}:{r}{w}")
                    })
                    .collect();
                format!(
                    "[{:?} ago, timeout {:?}, {} events {}]",
                    now.duration_since(wake.at),
                    wake.timeout,
                    wake.events,
                    events.join(" ")
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    })
}

/// How many of the returns from Poll in [`POLL_LOG`] were from a wait until a deadline (a timeout above zero).
#[cfg(test)]
pub(crate) fn deadline_wakes() -> usize {
    POLL_LOG.with(|log| {
        log.borrow()
            .iter()
            .filter(|wake| wake.timeout.is_some_and(|timeout| !timeout.is_zero()))
            .count()
    })
}

// The token of a listening socket. Its slot part is u32::MAX, so it does not overlap socket numbers (`Sock`), and
// its generation part is the listening socket's number, which is below u32::MAX (`Handle::listen` gives no
// larger one), so it does not overlap the waker (`usize::MAX`) either.
fn listener_token(number: usize) -> Token {
    Token(number << 32 | u32::MAX as usize)
}

// The number of the listening socket this token is for, if it is a listening socket's.
fn listener_number(token: Token) -> Option<usize> {
    (token.0 as u32 == u32::MAX).then_some(token.0 >> 32)
}

pub(crate) struct Listening {
    listener: Listener,
    // Accepting failed, and it waits for this retry timer.
    retry: Option<TimerId>,
    // Connections to accept may remain.
    again: bool,
}

// Where the listening socket with this number is in this thread's list, if this thread still has it. The list
// is short and is searched only when something happens to one socket.
fn listening_at(listening: &[Listening], number: usize) -> Option<usize> {
    listening
        .iter()
        .position(|at| at.listener.index() == number)
}

/// What is needed to run one thread's loop. Created before the thread is spawned.
pub(crate) struct Thread<M> {
    seat: Seat<M>,
    handle: Handle<M>,
    thread: usize,
    event_capacity: usize,
    count_sources: bool,
    sizes: Sizes,
    read_policy: crate::ReadPolicy,
    listeners: Vec<Listener>,
}

/// What is built inside the thread, up to the buffer pool.
pub(crate) struct Prepared<M> {
    thread: Thread<M>,
    pool: Rc<Pool>,
}

impl<M> Thread<M> {
    pub(crate) fn new(
        seat: Seat<M>,
        handle: Handle<M>,
        thread: usize,
        event_capacity: usize,
        count_sources: bool,
        sizes: Sizes,
        read_policy: crate::ReadPolicy,
    ) -> Thread<M> {
        Thread {
            seat,
            handle,
            thread,
            event_capacity,
            count_sources,
            sizes,
            read_policy,
            listeners: Vec::new(),
        }
    }

    /// Registers the listening sockets with this thread's Poll.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let token = listener_token(listener.index());
        listener.register_token(self.seat.poll.registry(), token)?;
        self.listeners.push(listener);
        Ok(())
    }

    /// Setup inside the thread: builds the buffer pool. On Linux and macOS, if the address space of the buffer
    /// memory cannot be reserved, returns that error.
    pub(crate) fn prepare(self) -> io::Result<Prepared<M>> {
        let pool = Rc::new(Pool::new(self.sizes)?);
        Ok(Prepared { thread: self, pool })
    }
}

impl<M> Prepared<M> {
    /// Creates this thread's handler and runs the loop until the runtime stops. On return the handler is dropped
    /// first, then the file table (joining the file thread after the call it is in), the socket
    /// table (closing open sockets), the buffer pool, and Poll, in that order.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
        M: Send + 'static,
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        let Prepared { thread, pool } = self;
        let Thread {
            seat,
            handle,
            thread,
            event_capacity,
            count_sources,
            sizes: _,
            read_policy,
            listeners,
        } = thread;
        // What is declared later is dropped first.
        let Seat { mut poll, inbox } = seat;
        let mut events = Events::with_capacity(event_capacity);
        let mut timers = Timers::default();
        let mut meter = LoopMeter::default();
        let mut socks = Socks::new(poll.registry().try_clone()?, Rc::clone(&pool), read_policy);
        // Declared after Poll and the socket table, so it is dropped before them: dropping it joins the file
        // thread, which may still wake this thread's Poll with the result of the call it is in.
        let mut files = Files::new(handle.clone(), thread, cpu);
        // Declared after the file table, so it is dropped before it: however this thread ends, the runtime is
        // stopped before this one waits for its file thread, which may be in a long call.
        let _stop = StopOnExit(handle.clone());
        let buffers = Buffers {
            pool: Rc::clone(&pool),
        };
        let mut listening: Vec<Listening> = listeners
            .into_iter()
            .map(|listener| Listening {
                listener,
                retry: None,
                again: false,
            })
            .collect();
        let mut handler = factory(&mut Context {
            socks: &mut socks,
            files: &mut files,
            buffers: &buffers,
            timers: &mut timers,
            meter: &mut meter,
            handle: &handle,
            thread,
            cpu,
            count_sources,
            now: Cell::new(None),
        });
        // Writes in the factory do not belong to any round.
        #[cfg(feature = "loop-profile")]
        {
            socks.profile = crate::LoopProfile::default();
        }
        // Whether the message queue may still hold messages not yet taken out.
        let mut mail_pending = false;
        // Whether file results may be waiting to be collected: put in its queue by the file thread, or left over
        // from a round that collected its limit.
        let mut files_pending = false;
        // The listening socket that accepts first in the next round: the one after the socket whose accepting
        // used up a round's room, so that the sockets left out in one round go first in the next.
        let mut accept_from = 0;
        loop {
            let busy = socks.busy()
                || mail_pending
                || files_pending
                || listening.iter().any(|at| at.again && at.retry.is_none());
            let release_at = pool.release_deadline();
            let (timeout, before) =
                wait::poll_timeout(busy, release::earliest(timers.next_deadline(), release_at));
            wait::wait(&mut poll, &mut events, timeout)?;
            #[cfg(test)]
            {
                POLL_WAKEUPS.with(|wakeups| wakeups.set(wakeups.get() + 1));
                log_wake(timeout, &events);
            }
            let state = handle.state();
            if state == STOPPED {
                return Ok(());
            }
            #[cfg(feature = "loop-profile")]
            let round = socks.profile.start();
            if state == NOT_LISTENING && !listening.is_empty() {
                close_listening(&mut listening, &mut timers, poll.registry());
            }
            // A turn requested in the last round comes as this round's after_completions.
            let mut delivered = socks.take_turn();
            let mut cx = Context {
                socks: &mut socks,
                files: &mut files,
                buffers: &buffers,
                timers: &mut timers,
                meter: &mut meter,
                handle: &handle,
                thread,
                cpu,
                count_sources,
                now: Cell::new(None),
            };

            // Fires due timers in deadline order, at most `TIMER_BATCH` of them (the rest are still due, so the
            // next round does not wait). Timers set while firing do not fire in this round. If there are no timers
            // and the pool does not want the clock either, the clock is not read.
            if cx.timers.next_deadline().is_some() || release_at.is_some() {
                let now = Instant::now();
                cx.now.set(Some(now));
                cx.meter.clocked(before, now);
                if release_at.is_some() {
                    profile!(
                        cx.socks,
                        reclamation,
                        release::report(thread, pool.release_due(now))
                    );
                }
                #[cfg(feature = "loop-profile")]
                let timers = cx.socks.profile.start();
                cx.timers.collect_due(now);
                while let Some((timer, owner)) = cx.timers.next_due() {
                    match owner {
                        Owner::Handler(data) => {
                            profile!(cx.socks, handlers, handler.timer(&mut cx, timer, data));
                            delivered = true;
                        }
                        Owner::ListenRetry(number) => {
                            // Closing a listening socket cancels its retry timer, so the socket is here.
                            if let Some(at) = listening_at(&listening, number) {
                                listening[at].retry = None;
                                listening[at].again = true;
                            }
                        }
                    }
                }
                #[cfg(feature = "loop-profile")]
                cx.socks.profile.finish(timers, |p| &mut p.timers);
            } else {
                cx.meter.unclocked();
            }

            // The waker is shared by messages and file results. Each has its own flag, so a wake for one does not
            // make the other's queue be looked at.
            let mut woken = false;
            for event in events.iter() {
                let token = event.token();
                if token == WAKER {
                    woken = true;
                } else if let Some(number) = listener_number(token) {
                    // An event Poll returned for a listening socket closed since finds no entry.
                    if let Some(at) = listening_at(&listening, number) {
                        listening[at].again = true;
                    }
                } else {
                    cx.socks.event(event);
                }
            }

            let count = listening.len();
            // Accepting counts only the completions it makes itself, not those that wait already: a handler that
            // keeps completions waiting cannot shut accepting out. Once it has made its room's worth, the sockets
            // after the one that used it up go first in the next round.
            let start = cx.socks.waiting_completions();
            for at in 0..count {
                let index = (accept_from + at) % count;
                let listening = &mut listening[index];
                if listening.again && listening.retry.is_none() {
                    delivered |= accept(&mut handler, &mut cx, listening, start);
                    if cx.socks.waiting_completions().saturating_sub(start) >= ACCEPT_ROOM {
                        accept_from = (index + 1) % count;
                        break;
                    }
                }
            }

            if woken {
                // Clear before dispatch. Work published later must cause a fresh wake.
                delivered |= cx.handle.take_remote_turn(thread);
            }
            if woken || mail_pending {
                let (pending, opened) = open_mail(
                    &inbox,
                    &mut handler,
                    &mut cx,
                    &mut listening,
                    poll.registry(),
                    mail_pending,
                );
                mail_pending = pending;
                delivered |= opened;
            }

            if woken || files_pending {
                // Turning the flag off comes before looking at the results, so a result put in after this wakes
                // the thread again ([`Handle::wake_files`]).
                if cx.handle.opening_files(thread) || files_pending {
                    files_pending = cx.files.collect(cx.socks);
                }
            }

            // Reads the sockets one by one. After a read that filled its buffers (bulk data), delivers what waits
            // right away, so that a handler sends what it received while the bytes are in the cache; otherwise
            // reads on and delivers at the end. Completions are delivered oldest first whatever made them, up to
            // the round's limit; reading goes on after that only until a round's worth waits (`Socks::read_next`).
            let mut reads = cx.socks.begin_reads();
            let mut left = COMPLETION_BATCH;
            let mut more = true;
            while more {
                more = profile!(cx.socks, reads, cx.socks.read_next(&mut reads));
                if more && !reads.full {
                    continue;
                }
                #[cfg(feature = "loop-profile")]
                let batch = cx.socks.profile.start();
                while left > 0 {
                    let Some(finished) = cx.socks.pop() else {
                        break;
                    };
                    if let Some(file) = finished.file {
                        cx.files.ended(file);
                    }
                    profile!(
                        cx.socks,
                        handlers,
                        handler.completed(&mut cx, finished.token, finished.completion)
                    );
                    delivered = true;
                    left -= 1;
                }
                #[cfg(feature = "loop-profile")]
                cx.socks.profile.finish(batch, |p| &mut p.completions);
            }
            cx.socks.end_reads(reads);

            if delivered {
                profile!(cx.socks, handlers, handler.after_completions(&mut cx));
            }
            #[cfg(feature = "loop-profile")]
            {
                cx.socks.profile.finish(round, |p| &mut p.other);
                cx.socks.profile.rounds += 1;
                cx.meter.completed = cx.socks.profile;
            }
        }
    }
}

/// Closes this thread's listening sockets: cancels the retry timers set for them, deregisters them, and drops
/// them. The list is left empty.
fn close_listening(listening: &mut Vec<Listening>, timers: &mut Timers, registry: &mio::Registry) {
    for listening in listening.drain(..) {
        close_one(listening, timers, registry);
    }
}

/// Closes one listening socket: cancels its retry timer, deregisters it, and drops it.
fn close_one(mut listening: Listening, timers: &mut Timers, registry: &mio::Registry) {
    if let Some(retry) = listening.retry {
        timers.cancel(retry);
    }
    listening.listener.deregister(registry);
}

/// One turn of a listening socket. Accepts until there are no connections left to accept, but after accepting up
/// to the limit, or once the completions made since `start` waited fill the room accepting has in a round
/// ([`ACCEPT_ROOM`]), finishes the rest in the next round. A listening socket with `Balance::Handler` asks the
/// handler (`place`) which thread takes each connection. A connection this thread takes is put in the socket table
/// and given to the handler; otherwise it goes into its thread's message queue. On an error that is not
/// limited to one connection, sets the retry timer, pauses until then, and reports to the handler. Returns
/// whether the handler was called (`place` included).
fn accept<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listening: &mut Listening,
    start: usize,
) -> bool {
    let index = listening.listener.index();
    let mut delivered = false;
    listening.again = false;
    let (handle, thread, count_sources) = (cx.handle, cx.thread, cx.count_sources);
    for _ in 0..ACCEPT_BATCH {
        // The completions a handler makes when it accepts (closing a connection it refuses, a send that ends at
        // once) wait for delivery like any other. Once accepting has made half a round's worth, the rest of the
        // connections wait for the next round: otherwise accepting alone could fill the round and pile up
        // completions faster than a round delivers them.
        if cx.socks.waiting_completions().saturating_sub(start) >= ACCEPT_ROOM {
            listening.again = true;
            return delivered;
        }
        // `place` is called only for a listening socket with `Balance::Handler`.
        let place = |peer| {
            delivered = true;
            profile!(cx.socks, handlers, handler.place(cx, index, peer))
        };
        match listening
            .listener
            .accept_one(handle, thread, count_sources, place)
        {
            Accept::Local(stream) => {
                delivered |= deliver(handler, cx, index, stream);
            }
            Accept::Remote { thread, stream } => {
                listen::hand_over(cx.handle, cx.count_sources, thread, index, stream)
            }
            Accept::Drained => return delivered,
            Accept::Skipped => {}
            Accept::Failed(error) => {
                let retry_at = Instant::now() + ACCEPT_RETRY_DELAY;
                listening.retry = Some(cx.timers.set(Some(retry_at), Owner::ListenRetry(index)));
                profile!(cx.socks, handlers, handler.accept_error(cx, index, error));
                return true;
            }
        }
    }
    listening.again = true;
    delivered
}

/// Puts a connection this thread takes into the socket table and gives it to the handler. Returns whether the
/// handler was called: it is not for a connection that is dead already, which is dropped.
fn deliver<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listener: usize,
    stream: TcpStream,
) -> bool {
    match cx.adopt(stream) {
        Ok(Some(sock)) => profile!(cx.socks, handlers, handler.accepted(cx, listener, sock)),
        Ok(None) => return false,
        Err(error) => profile!(
            cx.socks,
            handlers,
            handler.accept_error(cx, listener, error)
        ),
    }
    true
}

/// Takes messages from the message queue up to the limit and gives them to the handler. A listening socket
/// opened while the runtime runs is registered and put in `listening`, and a request to close one takes it out.
/// The first value is `true` if the limit was reached and messages may remain, and the second is `true` if the
/// handler was called.
///
/// Connections handed over by other threads count against a room of their own like accepting does
/// ([`ACCEPT_ROOM`] completions made by this call): past it the rest of the queue waits for the next round, so
/// handed-over connections that the handler closes at once cannot pile up completions faster than a round
/// delivers them.
///
/// Before taking anything out, it tells the senders that mail put in from now on must wake this thread again
/// ([`Handle::opening_mail`](crate::Handle::opening_mail)). Doing that after the queue is seen empty would strand
/// mail put in between the two. If no wake for mail was on its way and the last call left none (`left`), the
/// queue is empty and is not looked at.
pub(crate) fn open_mail<H: Handler>(
    inbox: &Receiver<Mail<H::Message>>,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listening: &mut Vec<Listening>,
    registry: &mio::Registry,
    left: bool,
) -> (bool, bool) {
    if !cx.handle.opening_mail(cx.thread) && !left {
        return (false, false);
    }
    let start = cx.socks.waiting_completions();
    let mut opened = false;
    for _ in 0..INBOX_BATCH {
        if cx.socks.waiting_completions().saturating_sub(start) >= ACCEPT_ROOM {
            return (true, opened);
        }
        match inbox.try_recv() {
            Ok(Mail::Accepted { listener, stream }) => {
                opened |= deliver(handler, cx, listener, stream);
            }
            Ok(Mail::Listen(mut listener)) => {
                // After a request to stop listening, or a stop, the socket is dropped, which closes it.
                if cx.handle.state() != RUNNING {
                    continue;
                }
                let number = listener.index();
                match listener.register_token(registry, listener_token(number)) {
                    // Connections that came before the registration may wait in the backlog queue, so it
                    // accepts once without waiting for an event.
                    Ok(()) => listening.push(Listening {
                        listener,
                        retry: None,
                        again: true,
                    }),
                    Err(error) => {
                        profile!(cx.socks, handlers, handler.accept_error(cx, number, error));
                        opened = true;
                    }
                }
            }
            Ok(Mail::Unlisten(number)) => {
                if let Some(at) = listening_at(listening, number) {
                    close_one(listening.swap_remove(at), cx.timers, registry);
                }
            }
            Ok(Mail::Message(message)) => {
                profile!(cx.socks, handlers, handler.message(cx, message));
                opened = true;
            }
            // Empty. This thread's handle also holds a sending end, so the queue is never disconnected.
            Err(_) => return (false, opened),
        }
    }
    (true, opened)
}

#[cfg(test)]
mod tests {
    use super::POLL_WAKEUPS;
    use crate::engine::BufferStore;
    use crate::{Balance, Builder, Runtime, TimerId};
    use crate::{Buf, Completion, Context, Handler, Sock};
    use std::io::{self, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::thread;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(10);
    // The upper bound on wakeups allowed while idle. One or two spurious events and one wakeup for the query do
    // not break the guarantee. A spinning loop wakes thousands of times in this time.
    const IDLE_WAKEUPS: usize = 4;

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    // A handler that arms a continuous receive on each accepted connection and reports what it receives. Work to
    // do on the thread is sent as a message.
    struct Probe {
        seen: Sender<Vec<u8>>,
        held: Vec<Buf>,
        // Accepted connections.
        socks: Vec<Sock>,
        // The results of the sends, in the order they arrived.
        sent: Vec<io::Result<usize>>,
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            self.socks.push(sock);
            cx.recv_vectored(sock, 0);
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, _token: u64, completion: Completion) {
            match completion {
                Completion::Recv(Ok(Some(buf)), _) => {
                    self.seen.send(cx.bytes(&buf).to_vec()).unwrap();
                    cx.release(buf);
                }
                Completion::Sent(result, None) => self.sent.push(result),
                _ => {}
            }
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    fn start(builder: Builder) -> (Runtime<Job>, Receiver<Vec<u8>>) {
        let (seen, seen_rx) = mpsc::channel();
        let runtime = builder
            .start(move |_cx| Probe {
                seen: seen.clone(),
                held: Vec::new(),
                socks: Vec::new(),
                sent: Vec::new(),
            })
            .unwrap();
        (runtime, seen_rx)
    }

    fn call<R: Send + 'static>(
        runtime: &Runtime<Job>,
        thread: usize,
        f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
        assert!(runtime.handle().send(thread, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    /// Defects caught: reading one buffer at a time even after a full read, filling several even after a
    /// read that was not full, or the completions of several buffers coming out of order. While receiving a large
    /// transfer, checks (buffers taken out to fill, bytes read) for each read.
    #[test]
    fn a_full_read_is_followed_by_a_multi_buffer_read() {
        const LEN: usize = 8 << 20;
        let (runtime, seen) = start(
            Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let (size, many) = call(&runtime, 0, |_probe, cx| {
            let sizes = cx.buffers.pool.sizes();
            super::READS.with(|reads| reads.borrow_mut().clear());
            (sizes.buffer, sizes.read_bufs)
        });
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        let data: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
        let sent = data.clone();
        let writer = thread::spawn(move || client.write_all(&sent).unwrap());
        let mut got = Vec::with_capacity(LEN);
        while got.len() < LEN {
            got.extend(seen.recv_timeout(TIMEOUT).unwrap());
        }
        writer.join().unwrap();
        assert!(got == data, "the bytes differ");
        let reads = call(&runtime, 0, |_probe, _cx| super::READS.take());
        let mut multi = 0;
        for pair in reads.windows(2) {
            let ((want, read), (next, _)) = (pair[0], pair[1]);
            let expected = if read == want * size { many } else { 1 };
            assert_eq!(
                next, expected,
                "after a read of {read} bytes into {want} buffers"
            );
            if next == many && pair[1].1 == many * size {
                multi += 1;
            }
        }
        assert!(
            multi > 0,
            "no full multi-buffer read in {} reads",
            reads.len()
        );
        runtime.stop();
        runtime.join().unwrap();
    }

    // Use a ceiling above the 64 KiB resume target so the three possible sizes are distinct.
    #[test]
    fn adaptive_receives_deliver_each_buffer_in_order() {
        let (runtime, seen) = start(
            Builder::new()
                .threads(1)
                .buffer_size(16 << 10)
                .read_size(256 << 10)
                .read_policy(crate::ReadPolicy::Adaptive)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let addr = runtime.local_addrs()[0];
        let data: Vec<u8> = (0..(4 << 20)).map(|i| (i % 251) as u8).collect();
        let sent = data.clone();
        let writer =
            thread::spawn(move || TcpStream::connect(addr).unwrap().write_all(&sent).unwrap());
        let mut received = Vec::new();
        while received.len() < data.len() {
            received.extend(seen.recv_timeout(TIMEOUT).unwrap());
        }
        writer.join().unwrap();
        assert!(received == data, "the bytes differ");
        let reads = call(&runtime, 0, |_probe, _cx| super::READS.take());
        assert_eq!(reads[0].0, 1);
        assert!(reads.iter().all(|&(n, _)| matches!(n, 1 | 4 | 16)));
        assert!(reads.iter().any(|&(n, _)| n == 16));
        runtime.stop();
        runtime.join().unwrap();
    }

    /// Defects caught: a first read on an accepted connection that finds nothing (in protocols where the server
    /// speaks first, every connection paid for it), and, with that read gone, bytes that came before the
    /// connection was registered never being read. The thread is held inside a message while the first client
    /// connects and writes, so its bytes are sent before the thread accepts and registers it.
    #[test]
    #[cfg(not(windows))]
    fn an_accepted_connection_is_read_only_once_bytes_come() {
        let (runtime, seen) = start(
            Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let addr = runtime.local_addrs()[0];
        call(&runtime, 0, |_probe, _cx| super::READS.take());
        let (started, is_busy) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let busy = Job(Box::new(move |_probe, _cx| {
            started.send(()).unwrap();
            released.recv_timeout(TIMEOUT).unwrap();
        }));
        assert!(runtime.handle().send(0, busy).is_ok());
        is_busy.recv_timeout(TIMEOUT).unwrap();
        let mut early = TcpStream::connect(addr).unwrap();
        early.write_all(b"early").unwrap();
        release.send(()).unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"early");
        let mut quiet = TcpStream::connect(addr).unwrap();
        let deadline = std::time::Instant::now() + TIMEOUT;
        while call(&runtime, 0, |probe, _cx| probe.socks.len()) < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "the second connection was not accepted"
            );
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(50));
        let reads = call(&runtime, 0, |_probe, _cx| super::READS.take());
        assert_eq!(
            reads,
            [(1, 5)],
            "reads other than the one that found the early bytes"
        );
        quiet.write_all(b"late").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"late");
        let reads = call(&runtime, 0, |_probe, _cx| super::READS.take());
        assert_eq!(reads.first(), Some(&(1, 4)));
        runtime.stop();
        runtime.join().unwrap();
    }

    // How many times the sleeping thread returned from Poll. Gives it time to fall asleep first. The query wakes
    // the thread once.
    fn wakeups(runtime: &Runtime<Job>) -> usize {
        thread::sleep(Duration::from_millis(50));
        call(runtime, 0, |_probe, _cx| POLL_WAKEUPS.get())
    }

    // How many times the thread woke between two queries `time` and 50 ms apart (`wakeups` sleeps 50 ms before
    // it asks). The wakeup of the second query is counted.
    fn idle_wakeups(runtime: &Runtime<Job>, time: Duration) -> usize {
        let before = wakeups(runtime);
        thread::sleep(time);
        wakeups(runtime) - before
    }

    // As `idle_wakeups`, for a thread whose buffer pool has its release window open, less the most wakeups the
    // pool's clock can cause in the time that passed: with more than `keep_min` buffers holding memory, the pool
    // makes the thread read the clock every `KEEP_WINDOW` (200 ms in test builds), so wakeups by it are at least
    // that far apart. A slow machine stretches the sleeps, so that number follows the time measured around the
    // two queries. Not for a thread whose window is off: there a wakeup by the clock is the defect to catch.
    fn idle_wakeups_beside_the_pool_clock(runtime: &Runtime<Job>, time: Duration) -> usize {
        thread::sleep(Duration::from_millis(50));
        let start = std::time::Instant::now();
        let before = call(runtime, 0, |_probe, _cx| POLL_WAKEUPS.get());
        thread::sleep(time + Duration::from_millis(50));
        let woke = call(runtime, 0, |_probe, _cx| POLL_WAKEUPS.get()) - before;
        let ticks =
            (start.elapsed().as_nanos() / crate::release::KEEP_WINDOW.as_nanos()) as usize + 1;
        woke.saturating_sub(ticks)
    }

    // Why the thread woke lately, for the message of a failed wakeup count.
    fn woke_by(runtime: &Runtime<Job>) -> String {
        call(runtime, 0, |_probe, _cx| super::wake_log())
    }

    /// Defect caught: a send whose write fails for lack of the OS's buffer memory after earlier writes of the same
    /// send succeeded reports the bytes counted so far, as other errors do. Such a write may have handed bytes on
    /// without counting them, so the handler would send the rest from a short count and repeat bytes. The send
    /// must end with the error. The first write here takes 5 bytes, the next fails with that error.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn a_lack_of_os_buffer_memory_after_a_partial_write_ends_the_send_with_the_error() {
        let (runtime, _seen) = start(
            Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        client.set_read_timeout(Some(TIMEOUT)).unwrap();
        let sock = loop {
            if let Some(sock) = call(&runtime, 0, |probe, _cx| probe.socks.first().copied()) {
                break sock;
            }
            thread::sleep(Duration::from_millis(1));
        };
        call(&runtime, 0, move |probe, cx| {
            super::WRITE_FAULTS.with(|faults| faults.borrow_mut().extend([Some(5), None]));
            let mut buf = cx.alloc().expect("a free buffer");
            cx.spare(&mut buf)[..11].copy_from_slice(b"hello world");
            buf.fill(11);
            cx.send(sock, &buf, 1);
            probe.held.push(buf);
        });
        let sent = loop {
            let sent = call(&runtime, 0, |probe, cx| {
                let sent = probe.sent.pop()?;
                for buf in probe.held.drain(..) {
                    cx.release(buf);
                }
                Some(sent)
            });
            if let Some(sent) = sent {
                break sent;
            }
            thread::sleep(Duration::from_millis(1));
        };
        let error = sent.expect_err("the send ends with the error");
        assert!(crate::sock::is_no_buffers(&error), "{error}");
        let mut got = [0; 5];
        client.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"hello");
        runtime.stop();
        runtime.join().unwrap();
    }

    // An idle connection with a receive armed does not wake the thread. On Windows `mio` re-enables every
    // registered direction on each `WouldBlock`, so if the runtime retried the blocked side, write events would
    // come endlessly (module docs of `socks`).
    #[test]
    fn an_idle_connection_with_a_receive_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        client.write_all(b"x").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"x");

        let woke = idle_wakeups(&runtime, Duration::from_millis(300));
        assert!(
            woke <= IDLE_WAKEUPS,
            "woke {woke} times: {}",
            woke_by(&runtime)
        );

        runtime.stop();
        runtime.join().unwrap();
    }

    // The loop does not spin even with the pool emptied and a connection with a receive armed. When data
    // arrives, that receive waits for buffers, and the loop sleeps while it waits. Returning the buffers, with no
    // new request, receives that data.
    #[test]
    fn running_out_of_buffers_with_a_receive_pending_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        call(&runtime, 0, |probe, cx| {
            while let Some(buf) = cx.alloc() {
                probe.held.push(buf);
            }
        });
        // Every buffer is taken out, so more than `keep_min` hold memory and, where the pool releases memory at
        // all, its release window is open: the wakeups counted below leave out what its clock can cause.
        // An accepted connection gets a receive armed right away (`Probe::accepted`).
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        let deadline = std::time::Instant::now() + TIMEOUT;
        while call(&runtime, 0, |probe, _cx| probe.socks.is_empty()) {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        let woke = idle_wakeups_beside_the_pool_clock(&runtime, Duration::from_millis(300));
        assert!(
            woke <= IDLE_WAKEUPS,
            "woke {woke} times: {}",
            woke_by(&runtime)
        );

        client.write_all(b"x").unwrap();
        thread::sleep(Duration::from_millis(50));
        let woke = idle_wakeups_beside_the_pool_clock(&runtime, Duration::from_millis(300));
        assert!(
            woke <= IDLE_WAKEUPS,
            "woke {woke} times: {}",
            woke_by(&runtime)
        );
        assert!(
            seen.try_recv().is_err(),
            "nothing is received without a buffer"
        );
        assert_eq!(call(&runtime, 0, |_probe, cx| cx.buffer_stats().waiting), 1);

        call(&runtime, 0, |probe, cx| {
            for buf in probe.held.drain(..) {
                cx.release(buf);
            }
        });
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"x");

        runtime.stop();
        runtime.join().unwrap();
    }

    enum Ask {
        // Report how many times this thread returned from Poll.
        Wakeups,
        // Set a timer to fire after this long.
        SetTimer(Duration),
    }

    // A handler that reports its wakeup count when queried, and reports when a timer it set fires. It does not
    // handle sockets.
    struct Sleeper {
        wakeups: Sender<usize>,
        fired: Sender<()>,
    }

    impl Handler for Sleeper {
        type Message = Ask;

        fn accepted(&mut self, _cx: &mut Context<'_, Ask>, _listener: usize, _sock: Sock) {}

        fn completed(&mut self, _cx: &mut Context<'_, Ask>, _token: u64, _completion: Completion) {}

        fn message(&mut self, cx: &mut Context<'_, Ask>, ask: Ask) {
            match ask {
                Ask::Wakeups => self.wakeups.send(POLL_WAKEUPS.get()).unwrap(),
                Ask::SetTimer(delay) => {
                    cx.set_timer_after(delay, 0);
                }
            }
        }

        fn timer(&mut self, _cx: &mut Context<'_, Ask>, _timer: TimerId, _data: usize) {
            self.fired.send(()).unwrap();
        }
    }

    #[test]
    fn idle_thread_sleeps_until_the_nearest_deadline_without_waking() {
        let (wakeups, wakeup_counts) = mpsc::channel();
        let (fired, fires) = mpsc::channel();
        let runtime = Builder::new()
            .threads(1)
            .start(move |_cx| Sleeper {
                wakeups: wakeups.clone(),
                fired: fired.clone(),
            })
            .unwrap();
        // Querying a sleeping thread wakes it exactly once. Gives it time to fall asleep first. If sent while the
        // thread is still running, the running cycle takes the message and the wakeup makes the next cycle spin
        // once, so the count is off.
        let ask = || {
            thread::sleep(Duration::from_millis(50));
            runtime.handle().send(0, Ask::Wakeups).unwrap();
            wakeup_counts.recv_timeout(TIMEOUT).unwrap()
        };

        // With no timers it sleeps with no deadline. The only increase during the pause is the one wakeup for the
        // second query.
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // Even with a timer set for a distant deadline, it does not wake before then (it does not wake
        // periodically).
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_secs(3600)))
            .unwrap();
        let before = ask();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(ask(), before + 1);

        // It sleeps without spinning until a near deadline. The deadline has a remainder of less than 1
        // millisecond. Had it spun, it would have woken thousands of times. The wakeups are one for the timer (one
        // or two more if the OS wakes it slightly early) and one for the last query.
        runtime
            .handle()
            .send(0, Ask::SetTimer(Duration::from_micros(400_300)))
            .unwrap();
        let before = ask();
        fires.recv_timeout(TIMEOUT).unwrap();
        let woke = ask() - before;
        assert!(woke <= 4, "woke {woke} times");

        runtime.stop();
        runtime.join().unwrap();
    }

    // A sleeping thread with a listening socket wakes exactly once for `stop_listening` with no client connecting,
    // and after closing the listening socket it sleeps again without waking.
    #[test]
    fn stop_listening_wakes_a_sleeping_thread_once() {
        let (wakeups, wakeup_counts) = mpsc::channel();
        let (fired, _fires) = mpsc::channel();
        let runtime = Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .start(move |_cx| Sleeper {
                wakeups: wakeups.clone(),
                fired: fired.clone(),
            })
            .unwrap();
        // Gives the thread time to fall asleep first; the query itself wakes it once.
        let ask = || {
            thread::sleep(Duration::from_millis(50));
            runtime.handle().send(0, Ask::Wakeups).unwrap();
            wakeup_counts.recv_timeout(TIMEOUT).unwrap()
        };

        let before = ask();
        runtime.stop_listening();
        // One wakeup for the request and one for the query.
        assert_eq!(ask(), before + 2);
        thread::sleep(Duration::from_millis(300));
        // Only the query wakes it.
        assert_eq!(ask(), before + 3);

        runtime.stop();
        runtime.join().unwrap();
    }

    /// Defect caught: every piece of mail wakes the thread with a system call of its own even when a wake is
    /// already on its way, or mail put in behind that wake is not delivered.
    #[test]
    fn mail_put_in_behind_a_pending_wake_does_not_wake_again_and_all_of_it_arrives() {
        const MESSAGES: usize = 100;
        let (runtime, _seen) = start(Builder::new().threads(1));
        let handle = runtime.handle().clone();
        // Holds the thread inside a message. The thread has turned its flag off before taking this message out,
        // so the next piece of mail wakes it.
        let (entered, holding) = mpsc::channel();
        let (release, held) = mpsc::channel::<()>();
        let hold = Job(Box::new(move |_probe, _cx| {
            entered.send(()).unwrap();
            let _ = held.recv_timeout(TIMEOUT);
        }));
        assert!(handle.send(0, hold).is_ok());
        holding.recv_timeout(TIMEOUT).unwrap();

        let before = handle.wakes();
        let (arrived, arrivals) = mpsc::channel();
        for n in 0..MESSAGES {
            let arrived = arrived.clone();
            let job = Job(Box::new(move |_probe, _cx| arrived.send(n).unwrap()));
            assert!(handle.send(0, job).is_ok());
        }
        // Only the first of them found the flag off.
        assert_eq!(handle.wakes() - before, 1);

        release.send(()).unwrap();
        for n in 0..MESSAGES {
            assert_eq!(arrivals.recv_timeout(TIMEOUT).unwrap(), n);
        }
        runtime.stop();
        runtime.join().unwrap();
    }

    /// Defect caught: the thread does not turn its flag off when it takes its mail out, so mail sent after it
    /// has gone back to sleep wakes nobody.
    #[test]
    fn mail_for_a_thread_that_went_back_to_sleep_wakes_it_each_time() {
        let (runtime, _seen) = start(Builder::new().threads(1));
        for _ in 0..3 {
            // Gives the thread time to empty its queue and fall asleep.
            thread::sleep(Duration::from_millis(50));
            let before = runtime.handle().wakes();
            call(&runtime, 0, |_probe, _cx| ());
            assert_eq!(runtime.handle().wakes() - before, 1);
        }
        runtime.stop();
        runtime.join().unwrap();
    }

    // The socket count per thread.
    fn counts(runtime: &Runtime<Job>) -> Vec<usize> {
        call(runtime, 0, |_probe, cx| {
            cx.handle
                .sources()
                .iter()
                .map(|count| count.load(Relaxed))
                .collect()
        })
    }

    #[test]
    fn handoff_rejections_preserve_the_connection_and_its_single_owner() {
        use crate::poll::socks::{Fail, FAIL};
        use crate::{AttachError, DetachError};

        let (runtime, seen) = start(
            Builder::new()
                .threads(2)
                .balance(Balance::FewestSources)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(TIMEOUT)).unwrap();
        let (stream, _) = listener.accept().unwrap();
        let old = call(&runtime, 0, move |_, cx| {
            let sock = cx.attach(stream).unwrap();
            FAIL.set(Some(Fail::Deregister));
            assert!(matches!(cx.detach(sock), Err(DetachError::Retained(_))));
            cx.recv(sock, 1);
            sock
        });
        assert_eq!(counts(&runtime), [1, 0]);
        peer.write_all(b"a").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"a");

        let stream = call(&runtime, 0, move |_, cx| cx.detach(old).unwrap());
        peer.write_all(b"b").unwrap();
        let stream = call(&runtime, 1, move |_, cx| {
            FAIL.set(Some(Fail::Register));
            let Err(AttachError::Rejected { stream, .. }) = cx.attach_nonblocking(stream) else {
                panic!("destination did not return the socket");
            };
            stream
        });
        assert_eq!(counts(&runtime), [0, 0]);
        let new = call(&runtime, 0, move |_, cx| {
            let new = cx.attach_nonblocking(stream).unwrap();
            assert_ne!(old, new);
            assert!(cx.peer_addr(old).is_err());
            cx.recv(new, 2);
            cx.send_static(new, b"c", 3);
            new
        });
        assert_eq!(counts(&runtime), [1, 0]);
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"b");
        let mut reply = [0];
        peer.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"c");
        call(&runtime, 0, move |_, cx| cx.close(new, 4));
        runtime.stop();
        runtime.join().unwrap();
    }

    #[test]
    fn failed_handoff_rollback_closes_and_leaves_no_source() {
        use crate::poll::socks::{Fail, FAIL};
        use crate::{AttachError, DetachError};

        let (runtime, _seen) = start(
            Builder::new()
                .threads(1)
                .balance(Balance::FewestSources)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for fault in [Fail::Restore, Fail::Cleanup] {
            let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            peer.set_read_timeout(Some(TIMEOUT)).unwrap();
            let (stream, _) = listener.accept().unwrap();
            call(&runtime, 0, move |_, cx| {
                if fault == Fail::Cleanup {
                    FAIL.set(Some(fault));
                    assert!(matches!(cx.attach(stream), Err(AttachError::Closed(_))));
                } else {
                    let sock = cx.attach(stream).unwrap();
                    FAIL.set(Some(fault));
                    assert!(matches!(cx.detach(sock), Err(DetachError::Closed(_))));
                    assert!(cx.peer_addr(sock).is_err());
                }
            });
            assert_eq!(counts(&runtime), [0]);
            assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        }
        runtime.stop();
        runtime.join().unwrap();
    }

    #[test]
    fn fewest_sources_counts_sockets_as_they_take_and_leave_a_slot() {
        let (runtime, _seen) = start(
            Builder::new()
                .threads(2)
                .balance(Balance::FewestSources)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let target = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = target.local_addr().unwrap();

        // Starting a connection adds one, and closing it subtracts one. Closing again with the dead number does
        // not subtract again.
        let sock = call(&runtime, 0, move |_probe, cx| cx.connect(addr, 1));
        assert_eq!(counts(&runtime), [1, 0]);
        call(&runtime, 0, move |_probe, cx| {
            cx.close(sock, 2);
            cx.close(sock, 3);
        });
        assert_eq!(counts(&runtime), [0, 0]);

        // A connection that fails on the spot and is a dead number from the start neither adds nor subtracts.
        #[cfg(unix)]
        {
            let broadcast = "255.255.255.255:80".parse().unwrap();
            let before_close = call(&runtime, 0, move |_probe, cx| {
                let dead = cx.connect(broadcast, 4);
                let counted = cx.handle.sources()[0].load(Relaxed);
                cx.close(dead, 5);
                counted
            });
            assert_eq!(before_close, 0);
            assert_eq!(counts(&runtime), [0, 0]);
        }

        // Attaching adds one, and detaching subtracts one.
        let client = TcpStream::connect(addr).unwrap();
        call(&runtime, 1, move |_probe, cx| {
            let sock = cx.attach(client).unwrap();
            assert_eq!(cx.handle.sources()[1].load(Relaxed), 1);
            drop(cx.detach(sock).unwrap());
        });
        assert_eq!(counts(&runtime), [0, 0]);

        // An accepted connection is counted on the thread it is given to. A connection thread 0 hands to thread 1
        // is also counted only once, in thread 1's count.
        let mut clients = Vec::new();
        for _ in 0..4 {
            let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
            client.write_all(b"x").unwrap();
            clients.push(client);
        }
        let deadline = std::time::Instant::now() + TIMEOUT;
        while counts(&runtime) != [2, 2] {
            assert!(
                std::time::Instant::now() < deadline,
                "{:?}",
                counts(&runtime)
            );
            thread::sleep(Duration::from_millis(10));
        }

        runtime.stop();
        runtime.join().unwrap();
    }

    /// Defect caught: a connection dropped because the peer reset it before it was accepted keeps its place in
    /// the socket count, on the thread that accepted it or on a thread it was handed to. Only macOS drops such a
    /// connection after the accept; Linux hands it to the handler.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_connection_dropped_as_reset_gives_its_count_back() {
        let (runtime, seen) = start(
            Builder::new()
                .threads(2)
                .balance(Balance::FewestSources)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let addr = runtime.local_addrs()[0];
        // Both threads are held, so every client below waits in the accept queue until they are let go.
        let mut releases = Vec::new();
        for thread in 0..2 {
            let (started, holding) = mpsc::channel();
            let (release, held) = mpsc::channel::<()>();
            let job = Job(Box::new(move |_probe, _cx| {
                started.send(()).unwrap();
                let _ = held.recv_timeout(TIMEOUT);
            }));
            assert!(runtime.handle().send(thread, job).is_ok());
            holding.recv_timeout(TIMEOUT).unwrap();
            releases.push(release);
        }
        for _ in 0..4 {
            let client = TcpStream::connect(addr).unwrap();
            socket2::SockRef::from(&client)
                .set_linger(Some(Duration::ZERO))
                .unwrap();
            drop(client);
        }
        let mut live = TcpStream::connect(addr).unwrap();
        live.write_all(b"live").unwrap();
        for release in releases {
            release.send(()).unwrap();
        }

        // The live connection is the last in the accept queue: once its bytes arrive, the four before it were
        // accepted, and those handed to the other thread are in its mail, ahead of the calls below.
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"live");
        call(&runtime, 0, |_probe, _cx| ());
        call(&runtime, 1, |_probe, _cx| ());
        assert_eq!(counts(&runtime).iter().sum::<usize>(), 1);

        drop(live);
        runtime.stop();
        runtime.join().unwrap();
    }
}
