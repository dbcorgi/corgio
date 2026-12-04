//! The loop of the poll path. Each thread uses its own Poll alone.
//!
//! One round goes like this: get a batch of events from Poll (without waiting if completions to deliver, sockets
//! to read, a requested turn, messages, or connections to accept remain), check for stop, fire due timers, mark
//! sockets from the events to move pending requests forward, accept on the listening sockets, take messages up to
//! the limit, read the sockets with receives armed (up to one buffer per socket, by share if two or more groups
//! have receives armed), deliver completions up to the limit, and then call `after_completions` if anything was
//! delivered to the handler in that round.
//!
//! Waiting and the message limit come from `wait` (`wait::wait`, `wait::poll_timeout`, `INBOX_BATCH`). The stop
//! flag is checked only right after returning from Poll.
//!
//! When the buffer pool wants the clock to release unused memory (`Pool::release_deadline`), the clock is read
//! at the same place as when there are timers, and the wait is shortened to that time. Otherwise the clock is
//! not read.

use crate::buf::{Buffers, Sizes, Store};
use crate::handle::{Handle, Mail};
use crate::handler::{Backend, Context, Handler};
use crate::listen::{self, Accept, Listener, ACCEPT_BATCH, ACCEPT_RETRY_DELAY};
use crate::poll::pool::Pool;
use crate::poll::socks::Socks;
use crate::poll::wait::{self, Seat, INBOX_BATCH, WAKER};
use crate::release;
use crate::timers::{self, Owner, Timers};
use mio::net::TcpStream;
use mio::{Events, Token};
use std::io;
use std::rc::Rc;
use std::sync::mpsc::Receiver;

// The limit on completions delivered in one round. Beyond it, the rest are delivered in the next round without
// waiting. The io_uring path uses the same value.
pub(crate) const COMPLETION_BATCH: usize = 256;

#[cfg(test)]
thread_local! {
    /// How many times this thread's completion poll loop returned from Poll. Tests check that it does not spin.
    pub(crate) static POLL_WAKEUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many times the group queue took out a socket in rounds that split by share. Tests check that it does
    /// not split when it should not.
    pub(crate) static SHARE_POPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The largest number of bytes received in one round that splits by share. Tests check that the round limit
    /// applies.
    pub(crate) static ROUND_BYTES_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Among rounds that split by share, the number of rounds whose received bytes reached the round limit
    /// (`flows::R`), and the bytes each group received in those rounds. Tests check the split by share using only
    /// saturated rounds, regardless of the writers' speed.
    pub(crate) static FULL_ROUNDS: std::cell::RefCell<(usize, Vec<(crate::Group, usize)>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
    /// For each read on this thread, (buffers taken out to fill, bytes read, or 0 if blocked or an error). Tests
    /// check that several buffers are filled after a full read.
    pub(crate) static READS: std::cell::RefCell<Vec<(usize, usize)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

// The token of a listening socket. Its slot part is u32::MAX, so it does not overlap socket numbers (`Sock`), and
// its generation part is the position in this thread's list of listening sockets, so it does not overlap the
// waker (`usize::MAX`) either.
fn listener_token(at: usize) -> Token {
    Token(at << 32 | u32::MAX as usize)
}

fn listener_at(token: Token) -> Option<usize> {
    (token.0 as u32 == u32::MAX).then_some(token.0 >> 32)
}

struct Listening {
    listener: Listener,
    // Accepting failed, and it waits for the retry timer.
    paused: bool,
    // Connections to accept may remain.
    again: bool,
}

/// What is needed to run one thread's loop. Created before the thread is spawned.
pub(crate) struct Thread<M> {
    seat: Seat<M>,
    handle: Handle<M>,
    thread: usize,
    event_capacity: usize,
    count_sources: bool,
    sizes: Sizes,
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
    ) -> Thread<M> {
        Thread {
            seat,
            handle,
            thread,
            event_capacity,
            count_sources,
            sizes,
            listeners: Vec::new(),
        }
    }

    /// Registers the listening sockets with this thread's Poll.
    pub(crate) fn listen(&mut self, mut listener: Listener) -> io::Result<()> {
        let token = listener_token(self.listeners.len());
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
    /// first, then the socket table (closing open sockets), the buffer pool, and Poll, in that order.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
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
            listeners,
        } = thread;
        // What is declared later is dropped first.
        let Seat { mut poll, inbox } = seat;
        let mut events = Events::with_capacity(event_capacity);
        let mut timers = Timers::default();
        let mut socks = Socks::new(poll.registry().try_clone()?, Rc::clone(&pool));
        let buffers = Buffers {
            store: Store::Poll(Rc::clone(&pool)),
        };
        let mut listening: Vec<Listening> = listeners
            .into_iter()
            .map(|listener| Listening {
                listener,
                paused: false,
                again: false,
            })
            .collect();
        let mut handler = factory(&mut Context {
            backend: Backend::Poll(&mut socks),
            buffers: &buffers,
            timers: &mut timers,
            handle: &handle,
            thread,
            cpu,
            count_sources,
        });
        // Whether the message queue may still hold messages not yet taken out.
        let mut mail_pending = false;
        loop {
            let busy =
                socks.busy() || mail_pending || listening.iter().any(|at| at.again && !at.paused);
            let release_at = pool.release_deadline();
            let timeout =
                wait::poll_timeout(busy, release::earliest(timers.next_deadline(), release_at));
            wait::wait(&mut poll, &mut events, timeout)?;
            #[cfg(test)]
            POLL_WAKEUPS.with(|wakeups| wakeups.set(wakeups.get() + 1));
            if handle.is_stopped() {
                return Ok(());
            }
            // A turn requested in the last round comes as this round's after_completions.
            let mut delivered = socks.take_turn();
            let mut cx = Context {
                backend: Backend::Poll(&mut socks),
                buffers: &buffers,
                timers: &mut timers,
                handle: &handle,
                thread,
                cpu,
                count_sources,
            };

            // Fires due timers in deadline order. Timers set while firing fire in the next round. If there are no
            // timers and the pool does not want the clock either, the clock is not read.
            if cx.timers.next_deadline().is_some() || release_at.is_some() {
                let now = timers::now();
                if release_at.is_some() {
                    release::report(thread, pool.release_due(now));
                }
                cx.timers.collect_due(now);
                while let Some((timer, owner)) = cx.timers.next_due() {
                    match owner {
                        Owner::Handler(data) => {
                            handler.timer(&mut cx, timer, data);
                            delivered = true;
                        }
                        Owner::ListenRetry(at) => {
                            listening[at].paused = false;
                            listening[at].again = true;
                        }
                    }
                }
            }

            for event in events.iter() {
                let token = event.token();
                if token == WAKER {
                    mail_pending = true;
                } else if let Some(at) = listener_at(token) {
                    listening[at].again = true;
                } else {
                    cx.socks().event(event);
                }
            }

            for (at, listening) in listening.iter_mut().enumerate() {
                if listening.again && !listening.paused {
                    delivered |= accept(&mut handler, &mut cx, at, listening);
                }
            }

            if mail_pending {
                let (pending, opened) = open_mail(&inbox, &mut handler, &mut cx);
                mail_pending = pending;
                delivered |= opened;
            }

            cx.socks().read_round();

            for _ in 0..COMPLETION_BATCH {
                let Some(finished) = cx.socks().pop() else {
                    break;
                };
                handler.completed(&mut cx, finished.token, finished.completion);
                delivered = true;
            }

            if delivered {
                handler.after_completions(&mut cx);
            }
        }
    }
}

/// One turn of a listening socket. Accepts until there are no connections left to accept, but after accepting up
/// to the limit, finishes the rest in the next round. A connection this thread takes is put in the socket table
/// and given to the handler; otherwise it goes into its thread's message queue. On an error that is not
/// limited to one connection, sets the retry timer, pauses until then, and reports to the handler. Returns
/// `true` if the handler was called.
fn accept<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    at: usize,
    listening: &mut Listening,
) -> bool {
    let index = listening.listener.index();
    let mut delivered = false;
    listening.again = false;
    for _ in 0..ACCEPT_BATCH {
        match listening
            .listener
            .accept_one(cx.handle, cx.thread, cx.count_sources)
        {
            Accept::Local(stream) => {
                deliver(handler, cx, index, stream);
                delivered = true;
            }
            Accept::Remote { thread, stream } => {
                listen::hand_over(cx.handle, cx.count_sources, thread, index, stream)
            }
            Accept::Drained => return delivered,
            Accept::Skipped => {}
            Accept::Failed(error) => {
                let retry_at = timers::now() + ACCEPT_RETRY_DELAY;
                cx.timers.set(Some(retry_at), Owner::ListenRetry(at));
                listening.paused = true;
                handler.accept_error(cx, index, error);
                return true;
            }
        }
    }
    listening.again = true;
    delivered
}

/// Puts a connection this thread takes into the socket table and gives it to the handler.
fn deliver<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listener: usize,
    stream: TcpStream,
) {
    match cx.adopt(stream) {
        Ok(sock) => handler.accepted(cx, listener, sock),
        Err(error) => handler.accept_error(cx, listener, error),
    }
}

/// Takes messages from the message queue up to the limit and gives them to the handler. The first value is
/// `true` if the limit was reached and messages may remain, and the second is `true` if the handler was called.
/// The loop of the io_uring path uses this too (`Mail::Accepted` never comes on that path).
pub(crate) fn open_mail<H: Handler>(
    inbox: &Receiver<Mail<H::Message>>,
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
) -> (bool, bool) {
    let mut opened = false;
    for _ in 0..INBOX_BATCH {
        match inbox.try_recv() {
            Ok(Mail::Accepted { listener, stream }) => {
                // The sending thread already added this connection to this thread's count. Putting it in the
                // socket table adds it again.
                if cx.count_sources {
                    cx.handle.remove_source(cx.thread);
                }
                deliver(handler, cx, listener, stream);
            }
            Ok(Mail::Message(message)) => handler.message(cx, message),
            // Empty. This thread's handle also holds a sending end, so the queue is never disconnected.
            Err(_) => return (false, opened),
        }
        opened = true;
    }
    (true, opened)
}

#[cfg(test)]
mod tests {
    use super::POLL_WAKEUPS;
    // All of these check the poll loop's count (`POLL_WAKEUPS`) and a guarantee of the poll path (`Balance`), so
    // they start with `Io::Poll`. This is because on Linux with the `uring` feature on, `Io::Auto` chooses the
    // io_uring path.
    use crate::{Balance, Builder, Io, Runtime, TimerId};
    use crate::{Buf, Completion, Context, Handler, Sock};
    use std::io::Write;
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
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            self.socks.push(sock);
            cx.recv(sock, 0);
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, _token: u64, completion: Completion) {
            if let Completion::Recv(Ok(Some(buf)), _) = completion {
                self.seen.send(cx.bytes(&buf).to_vec()).unwrap();
                cx.release(buf);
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

    /// B-9. Defects caught: reading one buffer at a time even after a full read, filling several even after a
    /// read that was not full, or the completions of several buffers coming out of order. While receiving a large
    /// transfer, checks (buffers taken out to fill, bytes read) for each read.
    #[test]
    fn a_full_read_is_followed_by_a_multi_buffer_read() {
        const LEN: usize = 8 << 20;
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let (size, many) = call(&runtime, 0, |_probe, cx| {
            let sizes = match &cx.buffers.store {
                crate::buf::Store::Poll(pool) => pool.sizes(),
                #[cfg(all(target_os = "linux", feature = "uring"))]
                crate::buf::Store::Uring(_) => unreachable!("the poll path"),
            };
            super::READS.with(|reads| reads.borrow_mut().clear());
            (sizes.buffer, sizes.read / sizes.buffer)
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

    // How many times the sleeping thread returned from Poll. Gives it time to fall asleep first. The query wakes
    // the thread once.
    fn wakeups(runtime: &Runtime<Job>) -> usize {
        thread::sleep(Duration::from_millis(50));
        call(runtime, 0, |_probe, _cx| POLL_WAKEUPS.get())
    }

    // An idle connection with a receive armed does not wake the thread. On Windows `mio` re-enables every
    // registered direction on each `WouldBlock`, so if the runtime retried the blocked side, write events would
    // come endlessly (module docs of `socks`).
    #[test]
    fn an_idle_connection_with_a_receive_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        client.write_all(b"x").unwrap();
        assert_eq!(seen.recv_timeout(TIMEOUT).unwrap(), b"x");

        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");

        runtime.stop();
        runtime.join().unwrap();
    }

    // The loop does not spin even with the pool emptied and a connection with a receive armed. When data
    // arrives, that receive ends for lack of buffers (the handler does not re-arm it), and the loop does not spin
    // after that either. Re-arming after returning the buffers receives that data.
    #[test]
    fn running_out_of_buffers_with_a_receive_pending_does_not_spin() {
        let (runtime, seen) = start(
            Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap()),
        );
        call(&runtime, 0, |probe, cx| {
            while let Some(buf) = cx.alloc() {
                probe.held.push(buf);
            }
        });
        // An accepted connection gets a receive armed right away (`Probe::accepted`).
        let mut client = TcpStream::connect(runtime.local_addrs()[0]).unwrap();
        let deadline = std::time::Instant::now() + TIMEOUT;
        while call(&runtime, 0, |probe, _cx| probe.socks.is_empty()) {
            assert!(std::time::Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");

        client.write_all(b"x").unwrap();
        thread::sleep(Duration::from_millis(50));
        let before = wakeups(&runtime);
        thread::sleep(Duration::from_millis(300));
        let woke = wakeups(&runtime) - before;
        assert!(woke <= IDLE_WAKEUPS, "woke {woke} times");
        assert!(
            seen.try_recv().is_err(),
            "nothing is received without a buffer"
        );

        call(&runtime, 0, |probe, cx| {
            for buf in probe.held.drain(..) {
                cx.release(buf);
            }
            cx.recv(probe.socks[0], 0);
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
            .io(Io::Poll)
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
    fn fewest_sources_counts_sockets_as_they_take_and_leave_a_slot() {
        let (runtime, _seen) = start(
            Builder::new()
                .io(Io::Poll)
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
}

// Groups and receive flows: while at most one group has flow, the group queues are not touched; on every way a
// receive can end, its flow is taken away exactly once; and a round that splits by share does not receive more
// than the limit.
#[cfg(test)]
mod group_tests {
    use super::{FULL_ROUNDS, ROUND_BYTES_MAX, SHARE_POPS};
    use crate::flows::R;
    use crate::{Buf, Completion, Context, Handler, Sock};
    // These check the poll loop's counts (`SHARE_POPS`, `ROUND_BYTES_MAX`, `FULL_ROUNDS`), so they start with
    // `Io::Poll`. The same guarantees on the io_uring path are checked by the tests in `uring::run`.
    use crate::{Builder, Group, Io, Runtime, DEFAULT_SHARE};
    use std::io::{self, Write};
    use std::net::{Shutdown, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    // The bytes of one buffer (the default). A round that splits by share overshoots by less than this.
    const G: usize = crate::buf::DEFAULT_BUFFER_SIZE;
    // The bytes a writer thread writes at a time.
    const CHUNK: usize = 64 * 1024;

    const TIMEOUT: Duration = Duration::from_secs(10);
    // The receive tokens of A and B.
    const A: u64 = 1;
    const B: u64 = 2;

    type Work = dyn for<'a> FnOnce(&mut Grouped, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    #[derive(Debug)]
    enum Seen {
        Accepted(Sock),
        // (token, the number of bytes received, EOF (`None`), or an error, `more`)
        Recv(u64, io::Result<Option<usize>>, bool),
        Done(u64, io::Result<()>),
    }

    // A handler that only reports accepted connections. The test sets receives and groups through messages.
    // Received buffers are returned right away.
    struct Grouped {
        seen: Sender<Seen>,
        held: Vec<Buf>,
    }

    impl Handler for Grouped {
        type Message = Job;

        fn accepted(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            self.seen.send(Seen::Accepted(sock)).unwrap();
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            let seen = match completion {
                Completion::Recv(result, more) => {
                    let result = result.map(|buf| {
                        buf.map(|buf| {
                            let len = buf.len();
                            cx.release(buf);
                            len
                        })
                    });
                    Seen::Recv(token, result, more)
                }
                Completion::Sent(_) => unreachable!("nothing is sent"),
                Completion::Done(result) => Seen::Done(token, result),
            };
            // Dropped if the test has already let go of the receiving end (the end of the round limit tests).
            let _ = self.seen.send(seen);
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    struct Server {
        runtime: Runtime<Job>,
        seen: Receiver<Seen>,
    }

    impl Server {
        fn start() -> Server {
            let (seen, seen_rx) = mpsc::channel();
            let runtime = Builder::new()
                .io(Io::Poll)
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap())
                .start(move |_cx| Grouped {
                    seen: seen.clone(),
                    held: Vec::new(),
                })
                .unwrap();
            Server {
                runtime,
                seen: seen_rx,
            }
        }

        fn call<T: Send + 'static>(
            &self,
            f: impl FnOnce(&mut Grouped, &mut Context<'_, Job>) -> T + Send + 'static,
        ) -> T {
            let (reply, answer) = mpsc::channel();
            let job = Job(Box::new(move |g, cx| reply.send(f(g, cx)).unwrap()));
            assert!(self.runtime.handle().send(0, job).is_ok());
            answer.recv_timeout(TIMEOUT).unwrap()
        }

        fn next(&self) -> Seen {
            self.seen.recv_timeout(TIMEOUT).unwrap()
        }

        // Connects, and puts the socket the runtime accepted into `group`.
        fn accept(&self, group: Group) -> (TcpStream, Sock) {
            let client = TcpStream::connect(self.runtime.local_addrs()[0]).unwrap();
            client.set_write_timeout(Some(TIMEOUT)).unwrap();
            let sock = match self.next() {
                Seen::Accepted(sock) => sock,
                other => panic!("expected an accepted connection, got {other:?}"),
            };
            self.call(move |_g, cx| cx.set_group(sock, group)).unwrap();
            (client, sock)
        }

        // Waits until the receive of `token` has received all `len` bytes. Fails if anything else comes.
        fn receive(&self, token: u64, len: usize) {
            let mut got = 0;
            while got < len {
                match self.next() {
                    Seen::Recv(t, Ok(Some(n)), true) if t == token => got += n,
                    other => panic!("expected bytes for {token}, got {other:?}"),
                }
            }
            assert_eq!(got, len);
        }

        fn share_pops(&self) -> usize {
            self.call(|_g, _cx| SHARE_POPS.get())
        }

        fn stop(self) {
            self.runtime.stop();
            self.runtime.join().unwrap();
        }
    }

    // Defect this test catches: counting the number of created groups or the default group as groups with flow,
    // which sends a relay with one target down the share-splitting path.
    #[test]
    fn one_group_with_receives_never_touches_the_group_queues() {
        const LEN: usize = 4 * 1024 * 1024;
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [100, 200, 300].map(|share| cx.create_group(share).unwrap()));
        let mut writers = Vec::new();
        let accepted = [server.accept(groups[0]), server.accept(groups[0])];
        for (token, (mut client, sock)) in accepted.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            writers.push(thread::spawn(move || {
                client.write_all(&vec![1; LEN]).unwrap();
                client
            }));
        }
        let mut got = [0; 2];
        while got != [LEN; 2] {
            match server.next() {
                Seen::Recv(t, Ok(Some(n)), true) => got[t as usize] += n,
                other => panic!("{other:?}"),
            }
        }
        for writer in writers {
            drop(writer.join().unwrap());
        }
        assert_eq!(server.share_pops(), 0);
        server.stop();
    }

    // Checks that when only A receives, the group queues are bypassed (A is the only group with flow).
    fn alone(server: &Server, client: &mut TcpStream) {
        let before = server.share_pops();
        client.write_all(&[2; 256 * 1024]).unwrap();
        server.receive(A, 256 * 1024);
        assert_eq!(
            server.share_pops(),
            before,
            "still dividing after B's receive ended"
        );
    }

    // Checks that when A receives while B has a receive armed, the group queues are used (two groups have flow).
    fn divided(server: &Server, client: &mut TcpStream) {
        let before = server.share_pops();
        client.write_all(&[3; 256 * 1024]).unwrap();
        server.receive(A, 256 * 1024);
        assert!(
            server.share_pops() > before,
            "not dividing with two groups receiving"
        );
    }

    // Closes B's socket, then closes it again with the same number. The second gives `NotFound`. Neither closing
    // a socket whose receive has ended nor closing it again takes the flow away again (taking it away twice
    // stops the runtime thread with a debug assertion).
    fn close_twice(server: &Server, sock: Sock) {
        server.call(move |_g, cx| {
            cx.close(sock, 10);
            cx.close(sock, 11);
        });
        match server.next() {
            Seen::Done(10, Ok(())) => {}
            other => panic!("{other:?}"),
        }
        match server.next() {
            Seen::Done(11, Err(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
            other => panic!("{other:?}"),
        }
    }

    fn ended(seen: Seen) -> io::Result<Option<usize>> {
        match seen {
            Seen::Recv(B, result, false) => result,
            other => panic!("expected B's receive to end, got {other:?}"),
        }
    }

    // Defects this test catches: staying on the share-splitting path forever because one way a receive ends does
    // not take its flow away, and the count going wrong because the same receive is taken away twice.
    #[test]
    fn every_way_a_receive_ends_takes_its_flow_away_once() {
        let server = Server::start();
        let [group_a, group_b] =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let (mut client_a, sock_a) = server.accept(group_a);
        server.call(move |_g, cx| cx.recv(sock_a, A));
        alone(&server, &mut client_a);

        // EOF.
        let (client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        client.shutdown(Shutdown::Write).unwrap();
        assert!(matches!(ended(server.next()), Ok(None)));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // Error (reset).
        let (client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);
        assert!(ended(server.next()).is_err());
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // Out of buffers.
        let (mut client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(|g, cx| {
            while let Some(buf) = cx.alloc() {
                g.held.push(buf);
            }
        });
        client.write_all(b"x").unwrap();
        let error = ended(server.next()).unwrap_err();
        let no_buffers = crate::sock::no_buffers();
        assert_eq!(error.raw_os_error(), no_buffers.raw_os_error(), "{error}");
        server.call(|g, cx| {
            for buf in g.held.drain(..) {
                cx.release(buf);
            }
        });
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // The end of a one-shot receive.
        let (mut client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv_once(sock, B));
        divided(&server, &mut client_a);
        client.write_all(b"y").unwrap();
        assert!(matches!(ended(server.next()), Ok(Some(1))));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // Cancellation.
        let (_client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(move |_g, cx| cx.cancel_recv(sock, 20));
        assert!(ended(server.next()).is_err());
        assert!(matches!(server.next(), Seen::Done(20, Ok(()))));
        alone(&server, &mut client_a);
        close_twice(&server, sock);

        // Closing with a receive armed. Closing again gives `NotFound`.
        let (_client, sock) = server.accept(group_b);
        server.call(move |_g, cx| cx.recv(sock, B));
        divided(&server, &mut client_a);
        server.call(move |_g, cx| cx.close(sock, 30));
        assert!(ended(server.next()).is_err());
        assert!(matches!(server.next(), Seen::Done(30, Ok(()))));
        alone(&server, &mut client_a);
        server.call(move |_g, cx| cx.close(sock, 31));
        assert!(matches!(server.next(), Seen::Done(31, Err(_))));

        server.stop();
    }

    // Sets up two groups with the same share, arms receives on `busy[i]` connections that write nonstop and
    // `idle[i]` connections that send nothing in each group, and runs for a while. Returns how many times the
    // group queues took out a socket meanwhile, and the largest number of bytes received in one round.
    fn busy_rounds(busy: [usize; 2], idle: [usize; 2]) -> (usize, usize) {
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        let mut silent = Vec::new();
        let pouring = (0..2).flat_map(|at| vec![groups[at]; busy[at]]);
        let pouring: Vec<_> = pouring.map(|group| server.accept(group)).collect();
        for at in 0..2 {
            for _ in 0..idle[at] {
                let (client, sock) = server.accept(groups[at]);
                server.call(move |_g, cx| cx.recv(sock, u64::MAX >> 16));
                silent.push(client);
            }
        }
        for (token, (mut client, sock)) in pouring.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let chunk = vec![4; CHUNK];
                while !stop.load(Relaxed) && client.write_all(&chunk).is_ok() {}
            }));
        }
        // Runs for a while, draining the received completions.
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            match server.seen.recv_timeout(Duration::from_millis(10)) {
                Ok(Seen::Recv(_, Ok(Some(_)), true)) | Err(_) => {}
                Ok(other) => panic!("{other:?}"),
            }
        }
        let (pops, max) = server.call(|_g, _cx| (SHARE_POPS.get(), ROUND_BYTES_MAX.get()));
        stop.store(true, Relaxed);
        let Server { runtime, seen } = server;
        drop(seen);
        runtime.stop();
        runtime.join().unwrap();
        for writer in writers {
            writer.join().unwrap();
        }
        (pops, max)
    }

    // Defect this test catches: the limit on a round that splits by share not applying in the real loop.
    #[test]
    fn a_dividing_round_receives_at_most_r_and_one_read() {
        // 8 connections per group. If each does one read (the default `read_size`, 64 KiB), a round is twice R.
        let (pops, max) = busy_rounds([8, 8], [0, 0]);
        assert!(pops > 0, "never divided");
        assert!(max <= R + G, "a round received {max} bytes");
    }

    // Defect this test catches: leaving a round's bytes unused by the share of a group that has a receive armed
    // but nothing to receive.
    #[test]
    fn a_group_alone_with_data_gets_the_whole_round() {
        // A's 8 connections fill a round (R = 8 reads). B only has a receive armed.
        // If the writer threads are slow, the 8 may never all be full in any round. So instead of R, this checks
        // whether a round exceeds the value (R/2 + G) that the defect of leaving B's share (half of R) unused
        // cannot exceed.
        let (pops, max) = busy_rounds([8, 0], [0, 1]);
        assert!(pops > 0, "never divided");
        assert!(max > R / 2 + G, "a round received only {max} bytes");
    }

    // Defect this test catches: changing a share does not change the split. Moved from `tests/runtime/groups.rs`
    // (review ⑤, P2).
    //
    // Gives two groups with the same share 32 nonstop-writing connections each, and measures one window before
    // and one after raising group A's share ninefold. 32 connections fill nine tenths of a round even when a read
    // returns only one buffer (16 KiB), as it can when the kernel's receive buffer is small. A round in which
    // slow writers did not fill the round limit (`R`) reads everything there is regardless of share, so only the
    // bytes each group received in rounds that reached the limit (`FULL_ROUNDS`) are compared. If there are too
    // few such rounds, it fails with "not saturated".
    #[test]
    fn changed_share_changes_the_division() {
        const EACH: usize = 32;
        const MIN_FULL_ROUNDS: usize = 20;
        const WINDOW: Duration = Duration::from_millis(600);
        let server = Server::start();
        let groups =
            server.call(|_g, cx| [DEFAULT_SHARE; 2].map(|share| cx.create_group(share).unwrap()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = Vec::new();
        let pouring = (0..2).flat_map(|at| vec![groups[at]; EACH]);
        let pouring: Vec<_> = pouring.map(|group| server.accept(group)).collect();
        for (token, (mut client, sock)) in pouring.into_iter().enumerate() {
            server.call(move |_g, cx| cx.recv(sock, token as u64));
            let stop = Arc::clone(&stop);
            writers.push(thread::spawn(move || {
                let chunk = vec![4; CHUNK];
                while !stop.load(Relaxed) && client.write_all(&chunk).is_ok() {}
            }));
        }

        // Clears the previous count, runs for one window while draining received completions, and returns the
        // fraction group B received in rounds that reached the limit.
        let fraction_of_b = |server: &Server| -> f64 {
            server.call(|_g, _cx| FULL_ROUNDS.with(|full| *full.borrow_mut() = (0, Vec::new())));
            let deadline = Instant::now() + WINDOW;
            while Instant::now() < deadline {
                match server.seen.recv_timeout(Duration::from_millis(10)) {
                    Ok(Seen::Recv(_, Ok(Some(_)), true)) | Err(_) => {}
                    Ok(other) => panic!("{other:?}"),
                }
            }
            let (rounds, totals) =
                server.call(|_g, _cx| FULL_ROUNDS.with(|full| full.borrow().clone()));
            assert!(
                rounds >= MIN_FULL_ROUNDS,
                "not saturated: only {rounds} rounds reached R"
            );
            let bytes = |group: Group| {
                totals
                    .iter()
                    .find(|(g, _)| *g == group)
                    .map_or(0, |(_, bytes)| *bytes)
            };
            let (a, b) = (bytes(groups[0]), bytes(groups[1]));
            b as f64 / (a + b) as f64
        };

        let before = fraction_of_b(&server);
        // Raises group A's share ninefold. Group B receives one in ten.
        server.call(move |_g, cx| cx.set_share(groups[0], 9 * DEFAULT_SHARE).unwrap());
        let after = fraction_of_b(&server);

        stop.store(true, Relaxed);
        let Server { runtime, seen } = server;
        drop(seen);
        runtime.stop();
        runtime.join().unwrap();
        for writer in writers {
            writer.join().unwrap();
        }
        assert!(
            (0.3..0.7).contains(&before),
            "before the change B got {before}"
        );
        assert!(
            (0.03..0.25).contains(&after),
            "after the change B got {after}"
        );
    }
}
