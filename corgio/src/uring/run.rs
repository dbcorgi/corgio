//! The loop of the io_uring path. Each thread uses its own ring alone.
//!
//! A round does the same work as the poll path (`poll::run`), with io_uring: it decides how long to wait (it does
//! not wait if receives not yet armed from the group queues or messages not yet taken remain), submits the queued
//! requests and waits with one `io_uring_enter`, checks for stop, reads the clock only when there are timers and
//! fires the due timers, collects the completion queue up to the limit and delivers it to the handler, takes
//! messages up to the limit, arms this round's receives when dividing by share, and then calls
//! `after_completions` if anything was delivered to the handler in that round.
//!
//! So a round with no timers, no two or more groups with flow, and no messages makes 1 `io_uring_enter` and 0
//! clock reads. When the buffer pool wants the clock to release unused memory (`Pool::release_deadline`), the
//! clock is read in the same place as when there are timers, and the wait is shortened to that time.

use super::listen;
use super::pool::Pool;
use super::probe;
use super::ring::Ring;
use super::socks::{Reaped, Socks};
use super::unavailable;
use crate::buf::{Buffers, Sizes, Store};
use crate::handle::{Handle, Mail, Remote, Wake};
use crate::handler::{Backend, Context, Handler};
use crate::poll::run::{open_mail, COMPLETION_BATCH};
use crate::poll::wait;
use crate::release;
use crate::timers::{self, Owner, Timers};
use std::io;
use std::net::TcpListener;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::rc::Rc;
use std::sync::mpsc::{self, Receiver};

#[cfg(test)]
thread_local! {
    /// The number of rounds this thread's io_uring loop ran.
    pub(crate) static URING_ROUNDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// The number of buffers put into rings (summed over all rounds).
    pub(crate) static REFILLED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The number of receives that ended with `ENOBUFS` and were re-armed after a fill.
    pub(crate) static REARMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The maximum number of buffers put into rings in one round.
    pub(crate) static RING_TOUCHED_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The number of rounds filled in share mode and the total number of buffers put into rings in those rounds.
    pub(crate) static SHARED_FILLS: std::cell::Cell<(usize, usize)> =
        const { std::cell::Cell::new((0, 0)) };
    /// Among share-mode rounds, the number of rounds where the budget ran out while rings still wanted filling,
    /// and the number of buffers each group filled from the budget in those rounds. Checks that filling follows
    /// the shares regardless of the writers' speed.
    pub(crate) static FULL_FILLS: std::cell::RefCell<(usize, Vec<(crate::Group, usize)>)> =
        const { std::cell::RefCell::new((0, Vec::new())) };
    /// The number of buffers that came back in receive completions this round.
    pub(crate) static ROUND_BUFS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The maximum number of buffers that came back in receive completions in one round.
    pub(crate) static PER_ROUND_BUFS_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The number of receive buffer rings unregistered.
    pub(crate) static UNREGISTERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The number of times the cancel and the close of `close` were split into different submissions.
    pub(crate) static LINK_SPLITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// The number of times accept was re-armed on a listening socket.
    pub(crate) static ACCEPT_REARMS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Whether this thread registers receive buffer rings with INC (`IOU_PBUF_RING_INC`).
    pub(crate) static INC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The door of one thread: the eventfd used for wakeups and the receiving end of the message queue.
pub(crate) struct Door<M> {
    eventfd: OwnedFd,
    inbox: Receiver<Mail<M>>,
}

/// Creates the door of one thread, and the handle other threads use to put messages to that thread and wake it.
///
/// The eventfd is left blocking. A `Read` armed on a non-blocking eventfd ends with `EAGAIN` without waiting on
/// kernels that do not know `FMODE_NOWAIT`, and the loop can spin. The writer (`uring::wake`) blocks only when
/// the count overflows, so blocking is fine.
pub(crate) fn door<M>() -> io::Result<(Door<M>, Remote<M>)> {
    // SAFETY: A system call that takes only arguments. Failure is checked as a negative value.
    let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: A fd just created, and nothing else holds it.
    let eventfd = unsafe { OwnedFd::from_raw_fd(fd) };
    let waker = Wake::EventFd(eventfd.try_clone()?);
    let (sender, inbox) = mpsc::channel();
    Ok((Door { eventfd, inbox }, Remote { sender, waker }))
}

/// What is needed to run one thread's loop. Created before the thread is spawned.
pub(crate) struct Thread<M> {
    door: Door<M>,
    handle: Handle<M>,
    thread: usize,
    // This thread's listening sockets (in `Builder::listen` order).
    listeners: Vec<TcpListener>,
    sizes: Sizes,
}

/// What has been built inside the thread, up to the ring and the buffer pool.
pub(crate) struct Prepared<M> {
    thread: Thread<M>,
    socks: Socks,
    pool: Rc<Pool>,
}

impl<M> Thread<M> {
    pub(crate) fn new(
        door: Door<M>,
        handle: Handle<M>,
        thread: usize,
        listeners: Vec<TcpListener>,
        sizes: Sizes,
    ) -> Thread<M> {
        Thread {
            door,
            handle,
            thread,
            listeners,
            sizes,
        }
    }

    /// Preparation inside the thread: builds the ring, the shared buffer pool, and the default group's receive
    /// buffer ring (bgid 0). The ring is built on this thread, which submits to it, after pinning. It checks once,
    /// at first, whether buffer rings can be registered with INC (`probe::incremental`), and if not, runs without
    /// INC (with the `logging` feature on, one line to standard error).
    pub(crate) fn prepare(self) -> io::Result<Prepared<M>> {
        let ring = probe::new_ring()?;
        let inc = probe::incremental(&ring).map_err(|e| unavailable("register_buf_ring", e))?;
        #[cfg(feature = "logging")]
        if !inc {
            eprintln!(
                "corgio: thread {}: receive buffer rings without IOU_PBUF_RING_INC (Linux 6.12+): one buffer per receive",
                self.thread
            );
        }
        #[cfg(test)]
        INC.with(|registered| registered.set(inc));
        let pool = Rc::new(Pool::new(self.sizes)?);
        let mut ring = Ring::new(ring, Rc::clone(&pool), inc);
        let bgid = ring
            .add_group(crate::Group::default())
            .map_err(|e| unavailable("register_buf_ring", e))?;
        debug_assert_eq!(bgid, 0);
        let socks = Socks::new(ring, Rc::clone(&pool));
        Ok(Prepared {
            thread: self,
            socks,
            pool,
        })
    }
}

impl<M> Prepared<M> {
    /// Creates this thread's handler and runs the loop until the runtime stops. On return the handler is dropped
    /// first, then the ring (it cancels and waits for every pending request, then unregisters the buffer rings),
    /// the socket table (it closes the open fds), and the buffer pool, in that order. Returns the error if
    /// `io_uring_enter` fails, or if a group ring whose receives have all ended cannot be registered again after
    /// it is withdrawn.
    pub(crate) fn run<H, F>(self, cpu: Option<usize>, factory: F) -> io::Result<()>
    where
        H: Handler<Message = M>,
        F: FnOnce(&mut Context<'_, M>) -> H,
    {
        let Prepared {
            thread,
            socks,
            pool,
        } = self;
        let Thread {
            door,
            handle,
            thread,
            listeners,
            sizes: _,
        } = thread;
        let Door { eventfd, inbox } = door;
        // What is declared later is dropped first.
        let buffers = Buffers {
            store: Store::Uring(Rc::clone(&pool)),
        };
        let mut timers = Timers::default();
        let mut socks = socks;
        socks.arm_eventfd(eventfd.as_raw_fd());
        for (at, listener) in listeners.iter().enumerate() {
            socks.accept(at, listener.as_raw_fd());
        }
        let mut handler = factory(&mut Context {
            backend: Backend::Uring(&mut socks),
            buffers: &buffers,
            timers: &mut timers,
            handle: &handle,
            thread,
            cpu,
            count_sources: false,
        });
        // Whether the message queue may have messages not yet taken.
        let mut mail_pending = false;
        loop {
            let busy = socks.waiting() || mail_pending;
            let release_at = pool.release_deadline();
            let timeout =
                wait::poll_timeout(busy, release::earliest(timers.next_deadline(), release_at));
            socks.enter(timeout)?;
            #[cfg(test)]
            URING_ROUNDS.with(|rounds| rounds.set(rounds.get() + 1));
            if handle.is_stopped() {
                return Ok(());
            }
            let mut delivered = false;
            let mut cx = Context {
                backend: Backend::Uring(&mut socks),
                buffers: &buffers,
                timers: &mut timers,
                handle: &handle,
                thread,
                cpu,
                count_sources: false,
            };

            // Fires the due timers in deadline order. If there are no timers and the pool does not want the clock
            // either, the clock is not read.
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
                        Owner::ListenRetry(at) => listen::rearm(&mut cx, &listeners, at),
                    }
                }
            }

            // Collects and delivers the completion queue. It stops when the delivered completions reach the limit
            // and leaves the rest in the queue (the next round's wait returns right away if the queue has
            // completions).
            let mut count = 0;
            loop {
                while let Some(finished) = socks_of(&mut cx).pop_ready() {
                    handler.completed(&mut cx, finished.token, finished.completion);
                    count += 1;
                    delivered = true;
                }
                if count >= COMPLETION_BATCH {
                    break;
                }
                match socks_of(&mut cx).reap(COMPLETION_BATCH - count) {
                    None => break,
                    Some(Reaped::Nothing) => {}
                    Some(Reaped::Mail) => mail_pending = true,
                    Some(Reaped::Turn) => delivered = true,
                    Some(Reaped::Accept { at, result, more }) => {
                        if listen::on_accept(&mut handler, &mut cx, &listeners, at, result, more) {
                            count += 1;
                            delivered = true;
                        }
                    }
                }
            }

            if mail_pending {
                let (pending, opened) = open_mail(&inbox, &mut handler, &mut cx);
                mail_pending = pending;
                delivered |= opened;
            }

            socks_of(&mut cx).fill_round()?;

            if delivered {
                handler.after_completions(&mut cx);
            }
        }
    }
}

fn socks_of<'c, M>(cx: &'c mut Context<'_, M>) -> &'c mut Socks {
    match &mut cx.backend {
        Backend::Uring(socks) => socks,
        Backend::Poll(_) => unreachable!("the io_uring socket table on the poll path"),
    }
}

// Tests of the io_uring path. All start with `Io::Uring`. They are skipped where io_uring cannot be used (and
// fail if `CORGIO_TEST_REQUIRE_URING=1`). The runtime threads' counts are read through messages.
#[cfg(test)]
pub(crate) mod tests {
    use super::URING_ROUNDS;
    use crate::buf::Sizes;
    use crate::timers::CLOCK_READS;
    use crate::uring::probe;
    use crate::{Buf, Builder, Completion, Context, Handler, Io, Runtime, Sock, TimerId};
    use std::io::{self, ErrorKind, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    const TIMEOUT: Duration = Duration::from_secs(10);
    // The upper bound on wakeups allowed while idle (the same as the same test on the poll path). One wakeup for
    // the query and one or two without reason do not break the guarantee. A spinning loop wakes thousands of
    // times in this time.
    const IDLE_WAKEUPS: u64 = 4;

    // Whether io_uring can be used. If not, the test is skipped (and fails if `CORGIO_TEST_REQUIRE_URING=1`).
    pub(crate) fn available(name: &str) -> bool {
        match probe::check() {
            Ok(()) => true,
            Err(error) if std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() == Ok("1") => {
                panic!("CORGIO_TEST_REQUIRE_URING=1 but {error}")
            }
            Err(error) => {
                eprintln!("skipped {name}: {error}");
                false
            }
        }
    }

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    #[derive(Debug)]
    enum Seen {
        Accepted(usize, Sock),
        Recv(u64, io::Result<Option<Vec<u8>>>, bool),
        Sent(u64, io::Result<usize>),
        Done(u64, io::Result<()>),
        // `enters()` and the time when the timer fired.
        Timer(u64, Instant),
        // When a receive that ended for lack of buffers arrived: `free_buffers()`, whether `alloc()` worked, and
        // the number of buffers held (INC pieces count as one per buffer).
        Starved(usize, bool, usize),
        // `accept_error` was called.
        AcceptError(io::Error),
    }

    // A handler that reports what it saw. With `echo` it sends received buffers back unchanged, and with `keep`
    // it holds received buffers.
    struct Probe {
        seen: Sender<Seen>,
        echo: bool,
        keep: bool,
        held: Vec<Buf>,
        sending: Vec<(u64, Buf)>,
        // Inside the handler's message handling (checks whether the handler is called again inside a request
        // method).
        inside: bool,
        // If set, received data is not reported; the bytes are counted per token, checked against the pattern
        // (`pattern`), and released. The token is the count's slot number.
        sink: Option<Arc<Vec<std::sync::atomic::AtomicU64>>>,
        // For each `sink` token, the position of the next byte to receive.
        offsets: std::collections::HashMap<u64, u64>,
        // Received buffers of this token are counted and checked, then held instead of released (`held`).
        hold: Option<u64>,
        // Buffers to send that the test took and holds.
        kept: Vec<Buf>,
    }

    // The byte at position `offset` of the stream.
    fn pattern(offset: u64) -> u8 {
        (offset % 251) as u8
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            if self.echo {
                cx.recv(sock, sock_token(sock));
            }
            let _ = self.seen.send(Seen::Accepted(cx.thread(), sock));
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            assert!(!self.inside, "a completion inside a request method");
            let seen = match completion {
                Completion::Recv(Ok(Some(buf)), more) if self.sink.is_some() && more => {
                    let offset = self.offsets.entry(token).or_insert(0);
                    for &byte in cx.bytes(&buf).iter() {
                        assert_eq!(byte, pattern(*offset), "token {token} at {offset}");
                        *offset += 1;
                    }
                    let counts = self.sink.as_ref().expect("sink");
                    counts[token as usize].fetch_add(buf.len() as u64, Relaxed);
                    if self.hold == Some(token) {
                        self.held.push(buf);
                    } else {
                        cx.release(buf);
                    }
                    return;
                }
                Completion::Recv(Ok(Some(buf)), more) if self.echo => {
                    let sock = token_sock(token);
                    cx.send(sock, &buf, token);
                    self.sending.push((token, buf));
                    if !more {
                        cx.recv(sock, token);
                    }
                    return;
                }
                Completion::Recv(Ok(Some(buf)), more) if self.keep => {
                    self.held.push(buf);
                    Seen::Recv(token, Ok(Some(Vec::new())), more)
                }
                Completion::Recv(Err(error), false)
                    if error.raw_os_error() == Some(libc::ENOBUFS) =>
                {
                    let alloc = cx.alloc();
                    let allocated = alloc.is_some();
                    if let Some(buf) = alloc {
                        cx.release(buf);
                    }
                    let _ = self.seen.send(Seen::Starved(
                        cx.free_buffers(),
                        allocated,
                        self.held
                            .iter()
                            .map(|buf| buf.bid)
                            .collect::<std::collections::HashSet<_>>()
                            .len(),
                    ));
                    Seen::Recv(token, Err(error), false)
                }
                Completion::Recv(result, more) => {
                    let result = result.map(|buf| {
                        buf.map(|buf| {
                            let bytes = cx.bytes(&buf).to_vec();
                            cx.release(buf);
                            bytes
                        })
                    });
                    Seen::Recv(token, result, more)
                }
                Completion::Sent(result) => {
                    if let Some(at) = self.sending.iter().position(|(t, _)| *t == token) {
                        let (_, buf) = self.sending.swap_remove(at);
                        cx.release(buf);
                    }
                    if self.echo {
                        return;
                    }
                    Seen::Sent(token, result)
                }
                Completion::Done(result) => Seen::Done(token, result),
            };
            let _ = self.seen.send(seen);
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            self.inside = true;
            (job.0)(self, cx);
            self.inside = false;
        }

        fn timer(&mut self, cx: &mut Context<'_, Job>, _timer: TimerId, _data: usize) {
            let _ = self.seen.send(Seen::Timer(cx.enters(), Instant::now()));
        }

        fn accept_error(&mut self, _cx: &mut Context<'_, Job>, _listener: usize, error: io::Error) {
            let _ = self.seen.send(Seen::AcceptError(error));
        }
    }

    // Carries the socket number in the receive token (so echo knows which socket to send back to).
    fn sock_token(sock: Sock) -> u64 {
        sock.key().as_usize() as u64 & crate::MAX_TOKEN
    }

    fn token_sock(token: u64) -> Sock {
        Sock::from_key(crate::slab::Key::from_usize(token as usize))
    }

    struct Server {
        runtime: Runtime<Job>,
        seen: Receiver<Seen>,
    }

    impl Server {
        fn start(threads: usize, echo: bool) -> Server {
            Server::start_sized(threads, echo, crate::buf::DEFAULT_BUFFER_SIZE)
        }

        // A runtime whose buffers are `buffer` bytes each.
        fn start_sized(threads: usize, echo: bool, buffer: usize) -> Server {
            let (seen, seen_rx) = mpsc::channel();
            let runtime = Builder::new()
                .io(Io::Uring)
                .threads(threads)
                .buffer_size(buffer)
                .read_size(buffer)
                .listen("127.0.0.1:0".parse().unwrap())
                .start(move |_cx| Probe {
                    seen: seen.clone(),
                    echo,
                    keep: false,
                    held: Vec::new(),
                    sending: Vec::new(),
                    inside: false,
                    sink: None,
                    offsets: std::collections::HashMap::new(),
                    hold: None,
                    kept: Vec::new(),
                })
                .unwrap();
            assert_eq!(runtime.io(), Io::Uring);
            Server {
                runtime,
                seen: seen_rx,
            }
        }

        fn call<R: Send + 'static>(
            &self,
            thread: usize,
            f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
        ) -> R {
            let (reply, answer) = mpsc::channel();
            let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
            assert!(self.runtime.handle().send(thread, job).is_ok());
            answer.recv_timeout(TIMEOUT).unwrap()
        }

        fn next(&self) -> Seen {
            self.seen.recv_timeout(TIMEOUT).unwrap()
        }

        fn accept(&self) -> (TcpStream, Sock) {
            let client = TcpStream::connect(self.runtime.local_addrs()[0]).unwrap();
            client.set_read_timeout(Some(TIMEOUT)).unwrap();
            client.set_write_timeout(Some(TIMEOUT)).unwrap();
            match self.next() {
                Seen::Accepted(_, sock) => (client, sock),
                other => panic!("expected an accepted connection, got {other:?}"),
            }
        }

        // `enters()` of a sleeping thread. First gives it time to fall asleep. The query wakes the thread once.
        fn enters(&self) -> u64 {
            thread::sleep(Duration::from_millis(50));
            self.call(0, |_probe, cx| cx.enters())
        }

        fn stop(self) {
            self.runtime.stop();
            self.runtime.join().unwrap();
        }
    }

    fn is_canceled(error: &io::Error) -> bool {
        error.raw_os_error() == Some(libc::ECANCELED)
    }

    mod stress;

    /// U-1. Defect caught: a round with nothing to do runs on without waiting.
    #[test]
    fn an_idle_connection_with_a_receive_does_not_spin() {
        if !available("an_idle_connection_with_a_receive_does_not_spin") {
            return;
        }
        let server = Server::start(1, false);
        let (mut client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.recv(sock, 1));
        client.write_all(b"x").unwrap();
        match server.next() {
            Seen::Recv(1, Ok(Some(bytes)), true) => assert_eq!(bytes, b"x"),
            other => panic!("{other:?}"),
        }
        let before = server.enters();
        thread::sleep(Duration::from_millis(300));
        let woke = server.enters() - before;
        assert!(woke <= IDLE_WAKEUPS, "entered {woke} times");
        server.stop();
    }

    /// U-2. Defect caught: each round makes extra enters or reads the clock.
    #[test]
    fn a_plain_round_is_one_enter_and_reads_no_clock() {
        if !available("a_plain_round_is_one_enter_and_reads_no_clock") {
            return;
        }
        let server = Server::start(1, true);
        let (mut client, _sock) = server.accept();
        let counters = |server: &Server| {
            server.call(0, |_probe, cx| {
                (cx.enters(), URING_ROUNDS.get(), CLOCK_READS.get())
            })
        };
        let (enters, rounds, clock) = counters(&server);
        let mut byte = [0; 1];
        for at in 0..1000u32 {
            client.write_all(&[at as u8]).unwrap();
            client.read_exact(&mut byte).unwrap();
            assert_eq!(byte[0], at as u8);
        }
        // A round holding the message used for reading also makes one enter and zero clock reads, so the result is
        // the same without subtracting it.
        let (enters_after, rounds_after, clock_after) = counters(&server);
        let (enters, rounds) = (enters_after - enters, rounds_after - rounds);
        assert!(rounds >= 1000, "{rounds} rounds for 1000 round trips");
        assert_eq!(enters, rounds, "enters per round");
        assert_eq!(clock_after - clock, 0, "clock reads");
        server.stop();
    }

    /// U-3. Defect caught: spinning without an EXT_ARG deadline; treating `ETIME` as an error and ending the
    /// thread.
    #[test]
    fn a_timer_alone_sleeps_until_its_deadline() {
        if !available("a_timer_alone_sleeps_until_its_deadline") {
            return;
        }
        let server = Server::start(1, false);
        // The enter waiting for the second timer has no requests to submit, so it returns with `ETIME` when the
        // deadline passes (if it submitted requests, enter returns their count).
        let (set_at, deadlines) = server.call(0, |_probe, cx| {
            let now = Instant::now();
            let deadlines = [150, 300].map(|ms| now + Duration::from_millis(ms));
            for deadline in deadlines {
                cx.set_timer(deadline, 0);
            }
            (cx.enters(), deadlines)
        });
        for (at, deadline) in deadlines.into_iter().enumerate() {
            match server.next() {
                Seen::Timer(fired_at, now) => {
                    assert!(now >= deadline, "fired {:?} early", deadline - now);
                    // For each timer, the thread sleeps once until the deadline, wakes, and fires it. Up to one
                    // wakeup without reason is allowed.
                    let allowed = 3 * (at as u64 + 1);
                    let entered = fired_at - set_at;
                    assert!(entered <= allowed, "entered {entered} times");
                }
                other => panic!("{other:?}"),
            }
        }
        // The thread keeps running after the timers fire (`ETIME` is not an error).
        assert_eq!(server.call(0, |_probe, cx| cx.thread()), 0);
        server.stop();
    }

    /// U-4. Defect caught: `Done` is delivered as soon as the `Close` completion arrives.
    #[test]
    fn close_delivers_every_cancellation_before_its_done() {
        if !available("close_delivers_every_cancellation_before_its_done") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.recv(sock, 10));
        // The peer does not read. Send until sending blocks.
        loop {
            server.call(0, move |probe, cx| {
                let mut buf = cx.alloc().unwrap();
                let len = cx.spare(&mut buf).len();
                buf.fill(len);
                cx.send(sock, &buf, 20);
                probe.sending.push((20, buf));
            });
            match server.seen.recv_timeout(Duration::from_millis(300)) {
                Ok(Seen::Sent(20, Ok(_))) => {}
                Err(_) => break,
                Ok(other) => panic!("{other:?}"),
            }
        }
        server.call(0, move |_probe, cx| cx.close(sock, 30));
        // The end of the receive, the end of the send, and `Done` each come once, in the same order as on the poll
        // path. The order in which the kernel finishes cancellations is not fixed, so the closing record puts them
        // in order.
        match server.next() {
            Seen::Recv(10, Err(error), false) => assert!(is_canceled(&error), "{error}"),
            other => panic!("expected the receive's end first, got {other:?}"),
        }
        match server.next() {
            Seen::Sent(20, _) => {}
            other => panic!("expected the send's end second, got {other:?}"),
        }
        match server.next() {
            Seen::Done(30, result) => result.unwrap(),
            other => panic!("expected Done last, got {other:?}"),
        }
        assert!(server
            .seen
            .recv_timeout(Duration::from_millis(200))
            .is_err());
        server.stop();
    }

    /// U-5. Defect caught: with a `user_data` without a generation, a late completion attaches to a new socket.
    #[test]
    fn late_completions_of_a_closed_socket_never_reach_its_slot_successor() {
        if !available("late_completions_of_a_closed_socket_never_reach_its_slot_successor") {
            return;
        }
        let server = Server::start(1, false);
        let peers = TcpListener::bind("127.0.0.1:0").unwrap();
        for round in 0..20u64 {
            let (mut client_a, a) = server.accept();
            client_a.write_all(b"a").unwrap();
            let mut client_b = TcpStream::connect(peers.local_addr().unwrap()).unwrap();
            let (stream_b, _) = peers.accept().unwrap();
            let (token_a, close_a, token_b) = (round * 10 + 1, round * 10 + 2, round * 10 + 3);
            let b = server.call(0, move |_probe, cx| {
                cx.recv(a, token_a);
                // Close A and attach B right away so the same slot is reused.
                cx.close(a, close_a);
                let b = cx.attach(stream_b).unwrap();
                cx.recv(b, token_b);
                b
            });
            assert_eq!(
                b.key().as_usize() as u32,
                a.key().as_usize() as u32,
                "same slot"
            );
            assert_ne!(b, a);
            client_b.write_all(b"b").unwrap();
            let (mut closed, mut got_b) = (false, false);
            while !(closed && got_b) {
                match server.next() {
                    Seen::Recv(t, Err(error), false) if t == token_a => {
                        assert!(is_canceled(&error), "{error}")
                    }
                    Seen::Done(t, result) if t == close_a => {
                        result.unwrap();
                        closed = true;
                    }
                    Seen::Recv(t, Ok(Some(bytes)), true) if t == token_b => {
                        assert_eq!(bytes, b"b");
                        got_b = true;
                    }
                    other => panic!("round {round}: {other:?}"),
                }
            }
            server.call(0, move |_probe, cx| cx.close(b, 0));
            assert!(matches!(server.next(), Seen::Recv(t, Err(_), false) if t == token_b));
            assert!(matches!(server.next(), Seen::Done(0, Ok(()))));
        }
        server.stop();
    }

    /// A-9. Defect caught: an empty shared pool is silently deferred and the handler waits forever / a re-armed
    /// receive does not receive the remaining data.
    #[test]
    fn pool_exhaustion_still_ends_receives_with_enobufs() {
        if !available("pool_exhaustion_still_ends_receives_with_enobufs") {
            return;
        }
        let server = Server::start(1, false);
        let (client, sock) = server.accept();
        server.call(0, move |probe, cx| {
            probe.keep = true;
            cx.recv(sock, 1);
        });
        let stop = Arc::new(AtomicBool::new(false));
        let writer = {
            let stop = Arc::clone(&stop);
            let mut client = client.try_clone().unwrap();
            client
                .set_write_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            thread::spawn(move || {
                let chunk = vec![5; 64 * 1024];
                while !stop.load(Relaxed) {
                    match client.write(&chunk) {
                        Ok(_) => {}
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(e) => panic!("{e}"),
                    }
                }
            })
        };
        loop {
            match server.next() {
                Seen::Recv(1, Ok(Some(_)), true) => {}
                Seen::Starved(free, allocated, held) => {
                    assert_eq!(free, 0, "the pool is empty");
                    assert!(!allocated, "nothing is left to alloc");
                    assert_eq!(held, Sizes::default().count, "every buffer is held");
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert!(matches!(server.next(), Seen::Recv(1, Err(_), false)));
        stop.store(true, Relaxed);
        writer.join().unwrap();
        // Release the held buffers and re-arm. It receives what is left on the socket without new data.
        let free = server.call(0, move |probe, cx| {
            probe.keep = false;
            for buf in probe.held.drain(..) {
                cx.release(buf);
            }
            let free = cx.free_buffers();
            cx.recv(sock, 2);
            free
        });
        assert_eq!(
            free,
            Sizes::default().count,
            "released buffers went back to the pool"
        );
        match server.next() {
            Seen::Recv(2, Ok(Some(bytes)), true) => assert!(!bytes.is_empty()),
            other => panic!("{other:?}"),
        }
        drop(client);
        server.stop();
    }

    /// U-9. Defect caught: the handler is called on the spot, or the completion is left in the queue without a
    /// `NOP` and the thread sleeps.
    #[test]
    fn a_dead_sock_request_finishes_after_the_call_returns() {
        if !available("a_dead_sock_request_finishes_after_the_call_returns") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |_probe, cx| cx.close(sock, 1));
        assert!(matches!(server.next(), Seen::Done(1, Ok(()))));
        // `Probe::message` calls this with `inside` set. If a completion comes inside a request method,
        // `completed` panics.
        server.call(0, move |probe, cx| {
            cx.recv(sock, 2);
            let buf = cx.alloc().unwrap();
            cx.send(sock, &buf, 3);
            cx.release(buf);
            cx.close(sock, 4);
            assert!(probe.inside);
        });
        let mut tokens = Vec::new();
        for _ in 0..3 {
            match server.next() {
                Seen::Recv(t, Err(e), false) | Seen::Sent(t, Err(e)) | Seen::Done(t, Err(e)) => {
                    assert_eq!(e.kind(), ErrorKind::NotFound);
                    tokens.push(t);
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(tokens, [2, 3, 4]);
        server.stop();
    }

    /// U-10. Defect caught: `Ring`'s `Drop` waits forever without submitting cancellations.
    #[test]
    fn a_handler_panic_with_requests_in_flight_joins_without_hanging() {
        if !available("a_handler_panic_with_requests_in_flight_joins_without_hanging") {
            return;
        }
        let server = Server::start(1, false);
        let (_client, sock) = server.accept();
        server.call(0, move |probe, cx| {
            cx.recv(sock, 1);
            let mut buf = cx.alloc().unwrap();
            buf.fill(1);
            cx.send(sock, &buf, 2);
            probe.sending.push((2, buf));
        });
        let Server { runtime, seen } = server;
        let job = Job(Box::new(move |_probe, _cx| {
            panic!("boom with requests in flight on {sock:?}");
        }));
        let _ = runtime.handle().send(0, job);
        let (joined, join) = mpsc::channel();
        thread::spawn(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runtime.join()));
            joined.send(result.is_err()).unwrap();
        });
        assert!(join.recv_timeout(TIMEOUT).unwrap(), "join did not panic");
        drop(seen);
    }

    /// U-11. Defect caught: the log message, the fallback direction.
    #[test]
    fn auto_logs_and_falls_back_when_the_check_fails() {
        let failed = || {
            Err(crate::uring::unavailable(
                "probe",
                io::Error::new(ErrorKind::Unsupported, "X"),
            ))
        };
        let (io, line) = probe::resolve(Io::Auto, failed).unwrap();
        assert_eq!(io, Io::Poll);
        assert_eq!(
            line.unwrap(),
            "corgio: io: poll (io_uring unavailable: probe: X)"
        );
        let (io, line) = probe::resolve(Io::Auto, || Ok(())).unwrap();
        assert_eq!(
            (io, line.unwrap().as_str()),
            (Io::Uring, "corgio: io: io_uring")
        );
        let (io, line) = probe::resolve(Io::Uring, || Ok(())).unwrap();
        assert_eq!(
            (io, line.unwrap().as_str()),
            (Io::Uring, "corgio: io: io_uring")
        );
        let error = probe::resolve(Io::Uring, failed).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
        assert_eq!(error.to_string(), "io_uring unavailable: probe: X");
        let (io, line) = probe::resolve(Io::Poll, || panic!("no check for poll")).unwrap();
        assert_eq!((io, line), (Io::Poll, None));
    }

    /// U-12. Defect caught: only thread 0 listens, or each thread picks port 0 separately.
    #[test]
    fn every_thread_accepts_on_its_own_reuseport_socket() {
        if !available("every_thread_accepts_on_its_own_reuseport_socket") {
            return;
        }
        const THREADS: usize = 4;
        const CONNS: usize = 64;
        let server = Server::start(THREADS, false);
        let addr = server.runtime.local_addrs()[0];
        assert_ne!(addr.port(), 0);
        let clients: Vec<TcpStream> = (0..CONNS)
            .map(|_| TcpStream::connect(addr).unwrap())
            .collect();
        let mut by_thread = [0usize; THREADS];
        for _ in 0..CONNS {
            match server.next() {
                Seen::Accepted(thread, _) => by_thread[thread] += 1,
                other => panic!("{other:?}"),
            }
        }
        let accepting = by_thread.iter().filter(|&&n| n > 0).count();
        eprintln!("accepted by thread: {by_thread:?}");
        assert!(accepting >= 2, "{by_thread:?}");
        drop(clients);
        server.stop();
    }

    fn uring_socks<'c>(cx: &'c mut Context<'_, Job>) -> &'c mut super::Socks {
        match &mut cx.backend {
            crate::handler::Backend::Uring(socks) => socks,
            crate::handler::Backend::Poll(_) => unreachable!("the io_uring path"),
        }
    }

    /// Review P1. Defect caught: the cancel and the close of `close` are put in one at a time, so if the
    /// submission queue fills between them, the two are split into different submissions (the link breaks and
    /// the close can run first).
    #[test]
    fn close_keeps_cancel_and_close_in_one_submission_at_a_full_queue() {
        if !available("close_keeps_cancel_and_close_in_one_submission_at_a_full_queue") {
            return;
        }
        let server = Server::start(1, false);
        let (mut client_a, a) = server.accept();
        let (_client_b, b) = server.accept();
        let (splits, shutdowns) = server.call(0, move |_probe, cx| {
            cx.recv(a, 1);
            // Fill the submission queue with B's write shutdowns, leaving only one slot.
            let mut shutdowns = 0u64;
            while uring_socks(cx).ring().sq_len() < 255 {
                cx.shutdown_write(b, 100 + shutdowns);
                shutdowns += 1;
            }
            let before = super::LINK_SPLITS.get();
            cx.close(a, 2);
            (super::LINK_SPLITS.get() - before, shutdowns)
        });
        assert_eq!(splits, 0, "cancel and close went to different submissions");
        let (mut recv_end, mut done, mut seen_shutdowns) = (false, false, 0);
        while !(recv_end && done && seen_shutdowns == shutdowns) {
            match server.next() {
                Seen::Recv(1, Err(error), false) => {
                    assert!(is_canceled(&error), "{error}");
                    recv_end = true;
                }
                Seen::Done(2, result) => {
                    assert!(recv_end, "Done before the receive's end");
                    result.unwrap();
                    done = true;
                }
                Seen::Done(t, _) if t >= 100 => seen_shutdowns += 1,
                other => panic!("{other:?}"),
            }
        }
        // The peer sees the close.
        let mut byte = [0; 1];
        assert_eq!(client_a.read(&mut byte).unwrap(), 0);
        server.stop();
    }

    /// Review P3 (accept). Defect caught: on an accept error not limited to one connection, no retry timer is set,
    /// or accept is re-armed right away and spins. An accept error on the listening socket cannot be produced in
    /// a test (io_uring reads the file descriptor limit when the request is armed), so `EMFILE` is passed
    /// directly to the function that handles that completion.
    #[test]
    fn an_accept_error_retries_after_half_a_second() {
        if !available("an_accept_error_retries_after_half_a_second") {
            return;
        }
        let server = Server::start(1, false);
        let (rearms, failed_at) = server.call(0, |probe, cx| {
            let rearms = super::ACCEPT_REARMS.get();
            let failed_at = Instant::now();
            super::listen::on_accept(probe, cx, &[], 0, -libc::EMFILE, false);
            (rearms, failed_at)
        });
        match server.next() {
            Seen::AcceptError(error) => assert_eq!(error.raw_os_error(), Some(libc::EMFILE)),
            other => panic!("{other:?}"),
        }
        // It is not re-armed before 0.5 seconds.
        thread::sleep(Duration::from_millis(300));
        assert_eq!(
            server.call(0, |_probe, _cx| super::ACCEPT_REARMS.get()),
            rearms
        );
        let deadline = Instant::now() + TIMEOUT;
        while server.call(0, |_probe, _cx| super::ACCEPT_REARMS.get()) == rearms {
            assert!(Instant::now() < deadline, "the accept was not retried");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(failed_at.elapsed() >= Duration::from_millis(500));
        // It still accepts after being re-armed.
        let (_client, _sock) = server.accept();
        server.stop();
    }

    // Tests of the per-group receive buffer rings (⑥-2 part A). `sink` counts the received data and checks the
    // pattern.
    mod groups {
        use super::*;
        use crate::uring::run::{PER_ROUND_BUFS_MAX, REARMS, RING_TOUCHED_MAX, UNREGISTERS};
        use crate::Group;
        use std::sync::atomic::AtomicU64;

        fn counts(n: usize) -> Arc<Vec<AtomicU64>> {
            Arc::new((0..n).map(|_| AtomicU64::new(0)).collect())
        }

        fn sink(server: &Server, counts: &Arc<Vec<AtomicU64>>) {
            let counts = Arc::clone(counts);
            server.call(0, move |probe, _cx| probe.sink = Some(counts));
        }

        // Accepts one connection, puts it in `group`, and arms a continuous receive with token `token`.
        fn accept_into(server: &Server, group: Group, token: u64) -> (TcpStream, Sock) {
            let (client, sock) = server.accept();
            server.call(0, move |_probe, cx| {
                cx.set_group(sock, group).unwrap();
                cx.recv(sock, token);
            });
            (client, sock)
        }

        // A thread that writes the pattern to `client` up to `limit` bytes (or until `stop` if none). Returns the
        // number of bytes written.
        fn pour(
            mut client: TcpStream,
            limit: Option<u64>,
            stop: Arc<AtomicBool>,
        ) -> thread::JoinHandle<u64> {
            client
                .set_write_timeout(Some(Duration::from_millis(100)))
                .unwrap();
            thread::spawn(move || {
                let mut offset = 0u64;
                let mut chunk = vec![0u8; 64 * 1024];
                while !stop.load(Relaxed) && limit.is_none_or(|limit| offset < limit) {
                    let len = limit.map_or(chunk.len(), |limit| {
                        (limit - offset).min(chunk.len() as u64) as usize
                    });
                    for (at, byte) in chunk[..len].iter_mut().enumerate() {
                        *byte = pattern(offset + at as u64);
                    }
                    match client.write(&chunk[..len]) {
                        Ok(n) => offset += n as u64,
                        Err(e)
                            if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(_) => break,
                    }
                }
                offset
            })
        }

        // Waits until `done` is true.
        fn until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
            let deadline = Instant::now() + limit;
            while !done() {
                assert!(Instant::now() < deadline, "timed out waiting for {what}");
                thread::sleep(Duration::from_millis(5));
            }
        }

        fn total(counts: &[AtomicU64], range: std::ops::Range<usize>) -> u64 {
            counts[range].iter().map(|count| count.load(Relaxed)).sum()
        }

        /// A-1. Defect caught: filling ignores the shares.
        #[test]
        fn uring_shares_one_to_three_divide_refilled_buffers() {
            if !available("uring_shares_one_to_three_divide_refilled_buffers") {
                return;
            }
            let server = Server::start(1, false);
            let counts = counts(16);
            sink(&server, &counts);
            let [g1, g3] = server.call(0, |_probe, cx| {
                [100, 300].map(|share| cx.create_group(share).unwrap())
            });
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..16u64 {
                let group = if token < 8 { g1 } else { g3 };
                let (client, _sock) = accept_into(&server, group, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            let (a0, b0) = (total(&counts, 0..8), total(&counts, 8..16));
            thread::sleep(Duration::from_secs(2));
            let (a1, b1) = (total(&counts, 0..8), total(&counts, 8..16));
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let ratio = (b1 - b0) as f64 / (a1 - a0) as f64;
            eprintln!("A-1 bytes: {} : {} (ratio {ratio:.2})", a1 - a0, b1 - b0);
            assert!((2.4..3.6).contains(&ratio), "ratio {ratio}");
            server.stop();
        }

        /// A-2. Defect caught: all groups share one buffer ring / the round is blocked by A.
        ///
        /// Checks the ring state directly (⑥-2 A review P3-5): A and B have different ring numbers, B's ring has
        /// buffers while B only has a receive armed and is idle, and every buffer A holds came from A's ring (the
        /// group of those buffers is A).
        #[test]
        fn an_empty_group_ring_does_not_stop_another_group() {
            if !available("an_empty_group_ring_does_not_stop_another_group") {
                return;
            }
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            // The handler holds the buffers A received. A's ring empties as it is used.
            server.call(0, |probe, _cx| probe.hold = Some(0));
            let stop = Arc::new(AtomicBool::new(false));
            let (client_a, _) = accept_into(&server, ga, 0);
            let writer = pour(client_a, Some(32 << 20), Arc::clone(&stop));
            let (mut client_b, _) = accept_into(&server, gb, 1);
            let (bgid_a, bgid_b) = server.call(0, move |_probe, cx| {
                let rings = &uring_socks(cx).ring().rings;
                (rings.bgid(ga), rings.bgid(gb))
            });
            assert_ne!(bgid_a, bgid_b, "both groups use one ring");
            let started = Instant::now();
            let mut offset = 0u64;
            let mut released = Instant::now();
            for _ in 0..100 {
                let message: Vec<u8> = (offset..offset + 100).map(pattern).collect();
                client_b.write_all(&message).unwrap();
                offset += 100;
                until("B's message", TIMEOUT, || counts[1].load(Relaxed) == offset);
                // B waits for the next message. Check until the end-of-round fill puts buffers into B's ring.
                until("a buffer in B's ring", TIMEOUT, || {
                    server.call(0, move |_probe, cx| {
                        let rings = &uring_socks(cx).ring().rings;
                        rings.get(bgid_b).inring > 0
                    })
                });
                let foreign = server.call(0, move |probe, cx| {
                    let crate::buf::Store::Uring(pool) = &cx.buffers.store else {
                        unreachable!("the io_uring path");
                    };
                    probe
                        .held
                        .iter()
                        .filter(|buf| pool.owner(buf.bid) != Some(ga))
                        .count()
                });
                assert_eq!(foreign, 0, "buffers A holds came from another ring");
                if released.elapsed() >= Duration::from_secs(1) {
                    server.call(0, |probe, cx| {
                        if let Some(buf) = probe.held.pop() {
                            cx.release(buf);
                        }
                    });
                    released = Instant::now();
                }
            }
            eprintln!("A-2: B's 100 messages in {:?}", started.elapsed());
            stop.store(true, Relaxed);
            server.call(0, |probe, cx| {
                probe.hold = None;
                for buf in probe.held.drain(..) {
                    cx.release(buf);
                }
            });
            writer.join().unwrap();
            server.stop();
        }

        /// A-3. Defect caught: `ENOBUFS` is passed to the handler, or the receive is not re-armed.
        #[test]
        fn enobufs_rearm_keeps_every_byte_in_order() {
            if !available("enobufs_rearm_keeps_every_byte_in_order") {
                return;
            }
            const LEN: u64 = 32 << 20;
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            // Only arm a receive on B, making two groups with flow (share mode).
            let (_client_b, _) = accept_into(&server, gb, 1);
            let (client_a, _) = accept_into(&server, ga, 0);
            let writer = pour(client_a, Some(LEN), Arc::new(AtomicBool::new(false)));
            until("A's bytes", Duration::from_secs(30), || {
                counts[0].load(Relaxed) == LEN
            });
            assert_eq!(writer.join().unwrap(), LEN);
            // The writer closes the connection when it finishes, so only one EOF comes. The receive must not end
            // before that and show up at the handler.
            match server.next() {
                Seen::Recv(0, Ok(None), false) => {}
                other => panic!("the handler saw a receive end before EOF: {other:?}"),
            }
            let rearms = server.call(0, |_probe, _cx| REARMS.get());
            eprintln!("A-3 rearms: {rearms}");
            assert!(rearms > 0);
            server.stop();
        }

        /// A-4. Defect caught: a socket whose receive ended with `ENOBUFS` is not re-armed and the EOF is lost /
        /// `ENOBUFS` is read as EOF.
        #[test]
        fn peer_close_on_an_empty_ring_is_delivered_as_eof() {
            if !available("peer_close_on_an_empty_ring_is_delivered_as_eof") {
                return;
            }
            const LEN: u64 = 128 << 10;
            let server = Server::start(1, false);
            let counts = counts(2);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 100].map(|share| cx.create_group(share).unwrap())
            });
            let (_client_b, _) = accept_into(&server, gb, 1);
            let (client_a, _) = accept_into(&server, ga, 0);
            // A's ring has only one standby buffer. Sending more than that and closing empties the ring, so the
            // receive ends with the EOF still left.
            let writer = pour(client_a, Some(LEN), Arc::new(AtomicBool::new(false)));
            assert_eq!(writer.join().unwrap(), LEN);
            match server.next() {
                Seen::Recv(0, Ok(None), false) => {}
                other => panic!("expected EOF, got {other:?}"),
            }
            assert_eq!(counts[0].load(Relaxed), LEN);
            assert!(server.call(0, |_probe, _cx| REARMS.get()) > 0);
            server.stop();
        }

        /// A-5. Defect caught: unregistering while a receive is pending / registering the same bgid again / not
        /// taking back the buffers in the ring.
        #[test]
        fn removing_a_group_unregisters_after_the_last_receive() {
            if !available("removing_a_group_unregisters_after_the_last_receive") {
                return;
            }
            let server = Server::start(1, false);
            let (_client, sock) = server.accept();
            let (group, free, unregisters) = server.call(0, |_probe, cx| {
                let group = cx.create_group(100).unwrap();
                (group, cx.free_buffers(), UNREGISTERS.get())
            });
            // Arm a receive, and wait until the end-of-round fill puts a standby buffer into G's ring and the
            // receive is armed. Several messages can be taken in one round, so it checks the number of armed
            // receives, not the number of rounds.
            server.call(0, move |_probe, cx| {
                cx.set_group(sock, group).unwrap();
                cx.recv(sock, 1);
            });
            until("the receive on G", TIMEOUT, || {
                server.call(0, move |_probe, cx| {
                    let rings = &uring_socks(cx).ring().rings;
                    rings.get(rings.bgid(group)).armed == 1
                })
            });
            let during = server.call(0, move |_probe, cx| {
                cx.close(sock, 2);
                cx.remove_group(group).unwrap();
                let during = UNREGISTERS.get();
                // A new group can be created while the ring being removed is still registered (no `EEXIST`).
                let fresh = cx.create_group(100).unwrap();
                cx.remove_group(fresh).unwrap();
                during
            });
            assert_eq!(during, unregisters, "unregistered before the receive ended");
            match server.next() {
                Seen::Recv(1, Err(error), false) => assert!(is_canceled(&error), "{error}"),
                other => panic!("{other:?}"),
            }
            assert!(matches!(server.next(), Seen::Done(2, Ok(()))));
            let (after, free_after) =
                server.call(0, |_probe, cx| (UNREGISTERS.get(), cx.free_buffers()));
            // G, and the new group, which had no pending receive and was unregistered right away.
            assert_eq!(after, unregisters + 2);
            assert_eq!(free_after, free, "buffers in the removed ring came back");
            server.stop();
        }

        /// A-6. Defect caught: the same buffer is put into two rings, or a buffer the handler holds is put into a
        /// ring.
        #[test]
        fn no_buffer_is_in_two_places_at_once() {
            if !available("no_buffer_is_in_two_places_at_once") {
                return;
            }
            const CONNS: usize = 32;
            let server = Server::start(1, false);
            let counts = counts(256);
            sink(&server, &counts);
            let mut groups = vec![Group::default()];
            groups.extend(server.call(0, |_probe, cx| {
                [100, 200, 300].map(|share| cx.create_group(share).unwrap())
            }));
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            // (token, socket, whether a receive is armed)
            let mut conns = Vec::new();
            let mut next_token = 0u64;
            let mut seed = 0x2545_f491_4f6c_dd1du64;
            let mut random = move |n: usize| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                (seed % n as u64) as usize
            };
            for at in 0..CONNS {
                let (client, sock) = accept_into(&server, groups[at % 4], next_token);
                writers.push(pour(client, None, Arc::clone(&stop)));
                conns.push((next_token, sock, true));
                next_token += 1;
            }
            // Waits for a receive to end (cancel, close).
            let ended = |token: u64, done: u64| {
                let (mut end, mut finished) = (false, false);
                while !(end && finished) {
                    match server.next() {
                        Seen::Recv(t, _, false) if t == token => end = true,
                        Seen::Done(t, _) if t == done => finished = true,
                        Seen::Recv(_, _, false) => {}
                        other => panic!("{other:?}"),
                    }
                }
            };
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut ops = 0;
            while Instant::now() < deadline {
                ops += 1;
                let at = random(CONNS);
                let (token, sock, armed) = conns[at];
                match random(4) {
                    0 if armed => {
                        server.call(0, move |_probe, cx| cx.cancel_recv(sock, 1 << 40));
                        ended(token, 1 << 40);
                        conns[at].2 = false;
                    }
                    0 | 1 if !armed => {
                        let group = groups[random(4)];
                        server.call(0, move |_probe, cx| {
                            cx.set_group(sock, group).unwrap();
                            cx.recv(sock, token);
                        });
                        conns[at].2 = true;
                    }
                    2 => {
                        let (group, share) = (groups[1 + random(3)], 1 + random(1000) as u32);
                        server.call(0, move |_probe, cx| cx.set_share(group, share).unwrap());
                    }
                    3 if next_token < 256 => {
                        server.call(0, move |_probe, cx| cx.close(sock, 2 << 40));
                        if armed {
                            ended(token, 2 << 40);
                        } else {
                            assert!(matches!(server.next(), Seen::Done(_, Ok(()))));
                        }
                        let (client, sock) = accept_into(&server, groups[random(4)], next_token);
                        writers.push(pour(client, None, Arc::clone(&stop)));
                        conns[at] = (next_token, sock, true);
                        next_token += 1;
                    }
                    _ => {}
                }
            }
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            eprintln!("A-6: {ops} operations, {} bytes", total(&counts, 0..256));
            assert!(total(&counts, 0..256) > 0);
            server.stop();
        }

        /// A-7. Defect caught: rings are always filled large, touching every buffer.
        #[test]
        fn a_single_group_ring_holds_only_what_it_uses() {
            if !available("a_single_group_ring_holds_only_what_it_uses") {
                return;
            }
            let server = Server::start(1, true);
            let mut clients: Vec<TcpStream> = (0..4).map(|_| server.accept().0).collect();
            let mut byte = [0; 1];
            for at in 0..1000u32 {
                let client = &mut clients[at as usize % 4];
                client.write_all(&[at as u8]).unwrap();
                client.read_exact(&mut byte).unwrap();
                assert_eq!(byte[0], at as u8);
            }
            let (ring_max, touched) = server.call(0, |_probe, cx| {
                let touched = match &cx.buffers.store {
                    crate::buf::Store::Uring(pool) => pool.touched(),
                    crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
                };
                (RING_TOUCHED_MAX.get(), touched)
            });
            eprintln!("A-7: RING_TOUCHED_MAX {ring_max}, touched {touched}");
            assert!(ring_max <= 8, "{ring_max} buffers published in one round");
            assert!(touched <= 16, "{touched} buffers touched");
            server.stop();
        }

        /// A-8. Defect caught: filling reads the clock or makes extra enters. Records the maximum number of
        /// buffers per round (`PER_ROUND_BUFS_MAX`) under a single-socket load (does not assert it).
        #[test]
        fn a_plain_round_is_still_one_enter_and_no_clock() {
            if !available("a_plain_round_is_still_one_enter_and_no_clock") {
                return;
            }
            const LEN: u64 = 32 << 20;
            let server = Server::start(1, false);
            let counts = counts(1);
            sink(&server, &counts);
            let (client, _sock) = accept_into(&server, Group::default(), 0);
            let before = server.call(0, |_probe, cx| {
                (cx.enters(), URING_ROUNDS.get(), CLOCK_READS.get())
            });
            let writer = pour(client, Some(LEN), Arc::new(AtomicBool::new(false)));
            until("the bytes", Duration::from_secs(30), || {
                counts[0].load(Relaxed) == LEN
            });
            writer.join().unwrap();
            let after = server.call(0, |_probe, cx| {
                (
                    cx.enters(),
                    URING_ROUNDS.get(),
                    CLOCK_READS.get(),
                    PER_ROUND_BUFS_MAX.get(),
                    REARMS.get(),
                )
            });
            let (enters, rounds, clock) =
                (after.0 - before.0, after.1 - before.1, after.2 - before.2);
            eprintln!(
                "A-8: {rounds} rounds, {enters} enters, {clock} clock reads, PER_ROUND_BUFS_MAX {}, rearms {}",
                after.3, after.4
            );
            assert_eq!(enters, rounds, "enters per round");
            assert_eq!(clock, 0, "clock reads");
            server.stop();
        }

        /// ⑥-2 A review P2-1. Defect caught: discarding the rings left at the end of a round erases the lead in
        /// shares, so a group with a small share also gets a buffer every round (1:10 is stuck at 1:7). B has
        /// enough connections to fill more than one round's budget. One per round exceeds the share only when the
        /// round's budget is small (8 buffers), so the runtime starts with 64 KiB buffers (the same as the
        /// review's reproduction).
        ///
        /// Comparing received bytes fails when running alongside other tests: the writers slow down and A does not
        /// have enough data to receive its share (then A's `deferred` was 0 but the ratio rose to 13.7). So it
        /// compares the number of buffers each group filled in the rounds where the budget ran out while rings
        /// still wanted filling (`FULL_FILLS`).
        #[test]
        fn uring_shares_one_to_ten_hold_across_rounds() {
            if !available("uring_shares_one_to_ten_hold_across_rounds") {
                return;
            }
            const A: u64 = 8;
            const B: u64 = 48;
            let server = Server::start_sized(1, false, 64 * 1024);
            let counts = counts((A + B) as usize);
            sink(&server, &counts);
            let [ga, gb] = server.call(0, |_probe, cx| {
                [100, 1000].map(|share| cx.create_group(share).unwrap())
            });
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..A + B {
                let group = if token < A { ga } else { gb };
                let (client, _sock) = accept_into(&server, group, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            server.call(0, |_probe, _cx| super::super::FULL_FILLS.take());
            thread::sleep(Duration::from_secs(2));
            let (rounds, fills) = server.call(0, |_probe, _cx| super::super::FULL_FILLS.take());
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let filled = |group| {
                fills
                    .iter()
                    .find(|(g, _)| *g == group)
                    .map_or(0, |(_, c)| *c)
            };
            let (a, b) = (filled(ga), filled(gb));
            assert!(rounds >= 100, "only {rounds} saturated rounds");
            let ratio = b as f64 / a as f64;
            eprintln!("P2-1 buffers over {rounds} saturated rounds: {a} : {b} (ratio {ratio:.2})");
            assert!((8.0..=12.0).contains(&ratio), "ratio {ratio:.2}");
            server.stop();
        }

        /// ⑥-2 A review P2-2. Defect caught: a ring left unfilled because the round's budget ran out looks idle in
        /// the next round and gets a standby buffer outside the budget. Every group receives without pause, so no
        /// ring is idle, and the average fill of share-mode rounds must not exceed the round's budget (with slack
        /// for a few standby buffers before the load settles).
        #[test]
        fn rings_short_of_budget_get_no_standby_buffer() {
            if !available("rings_short_of_budget_get_no_standby_buffer") {
                return;
            }
            const LIGHT: u64 = 15;
            let server = Server::start(1, false);
            let counts = counts(8 + LIGHT as usize);
            sink(&server, &counts);
            let heavy = server.call(0, |_probe, cx| cx.create_group(10000).unwrap());
            let stop = Arc::new(AtomicBool::new(false));
            let mut writers = Vec::new();
            for token in 0..8 {
                let (client, _sock) = accept_into(&server, heavy, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            for token in 8..8 + LIGHT {
                let light = server.call(0, |_probe, cx| cx.create_group(100).unwrap());
                let (client, _sock) = accept_into(&server, light, token);
                writers.push(pour(client, None, Arc::clone(&stop)));
            }
            thread::sleep(Duration::from_millis(300));
            let before = server.call(0, |_probe, _cx| super::super::SHARED_FILLS.get());
            thread::sleep(Duration::from_secs(1));
            let (after, budget) = server.call(0, |_probe, cx| {
                let sizes = match &cx.buffers.store {
                    crate::buf::Store::Uring(pool) => pool.sizes(),
                    crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
                };
                (
                    super::super::SHARED_FILLS.get(),
                    crate::flows::R / sizes.buffer,
                )
            });
            stop.store(true, Relaxed);
            for writer in writers {
                writer.join().unwrap();
            }
            let (rounds, buffers) = (after.0 - before.0, after.1 - before.1);
            let average = buffers as f64 / rounds as f64;
            eprintln!("P2-2: {buffers} buffers over {rounds} rounds, {average:.2} per round, budget {budget}");
            assert!(rounds > 0, "never divided");
            assert!(average <= budget as f64 + 0.5, "{average:.2} per round");
            server.stop();
        }

        /// ⑥-2 A review P2-3. Defect caught: buffers put into a group ring whose receives were all withdrawn do
        /// not return to the shared pool until the group is removed.
        #[test]
        fn a_ring_without_receives_returns_its_buffers() {
            if !available("a_ring_without_receives_returns_its_buffers") {
                return;
            }
            const CONNS: u64 = 8;
            const LEN: u64 = 16 << 20;
            let server = Server::start(1, false);
            let counts = counts(CONNS as usize);
            sink(&server, &counts);
            let free = server.call(0, |_probe, cx| cx.free_buffers());
            let mut socks = Vec::new();
            // The connections stay open (the receives end with a cancellation, not EOF).
            let mut clients = Vec::new();
            let mut writers = Vec::new();
            for token in 0..CONNS {
                let (client, sock) = accept_into(&server, Group::default(), token);
                let writer = client.try_clone().unwrap();
                writers.push(pour(writer, Some(LEN), Arc::new(AtomicBool::new(false))));
                clients.push(client);
                socks.push(sock);
            }
            until("the bytes", Duration::from_secs(30), || {
                total(&counts, 0..CONNS as usize) == CONNS * LEN
            });
            for writer in writers {
                assert_eq!(writer.join().unwrap(), LEN);
            }
            let inring = server.call(0, |_probe, cx| {
                let rings = &uring_socks(cx).ring().rings;
                rings.get(rings.bgid(Group::default())).inring
            });
            eprintln!("P2-3: {inring} buffers in the ring before the receives end");
            for (token, sock) in socks.into_iter().enumerate() {
                server.call(0, move |_probe, cx| {
                    cx.cancel_recv(sock, 100 + token as u64)
                });
            }
            // Each receive gets a cancelled end and the cancellation's `Done`.
            for _ in 0..2 * CONNS {
                match server.next() {
                    Seen::Recv(_, Err(error), false) => assert!(is_canceled(&error), "{error}"),
                    Seen::Done(_, result) => result.unwrap(),
                    other => panic!("{other:?}"),
                }
            }
            // With INC, a partially used buffer (at most one per ring) stays in the ring so the next receive
            // continues filling it.
            until("the ring's buffers", Duration::from_millis(500), || {
                server.call(0, |_probe, cx| {
                    let (inring, partial) = {
                        let rings = &uring_socks(cx).ring().rings;
                        let ring = rings.get(rings.bgid(Group::default()));
                        (ring.inring, ring.partial)
                    };
                    (inring == partial && partial <= 1).then(|| cx.free_buffers() + partial)
                }) == Some(free)
            });
            drop(clients);
            server.stop();
        }
    }

    // Tests of INC (`IOU_PBUF_RING_INC`). They run only when the thread registered with INC (with
    // `CORGIO_TEST_REQUIRE_URING=1`, it must have registered with INC).
    mod inc {
        use super::*;
        use crate::release::KEEP_MIN;
        use crate::uring::pool::{Loc, Pool};
        use crate::uring::run::INC;
        use crate::Group;
        use std::rc::Rc;
        use std::sync::atomic::AtomicU64;

        const BUFFER: usize = crate::buf::DEFAULT_BUFFER_SIZE;

        // Whether the thread registered with INC. With `CORGIO_TEST_REQUIRE_URING=1`, it must have.
        fn inc_on(server: &Server, name: &str) -> bool {
            let on = server.call(0, |_probe, _cx| INC.get());
            if !on {
                // INC starts at 6.12. Even in a CI job that requires io_uring, it is skipped on kernels 6.11 or
                // earlier.
                assert!(
                    std::env::var("CORGIO_TEST_REQUIRE_URING").as_deref() != Ok("1")
                        || kernel() < (6, 12, 0),
                    "the thread did not register IOU_PBUF_RING_INC"
                );
                eprintln!("skipped {name}: no IOU_PBUF_RING_INC");
            }
            on
        }

        // The kernel version (the first three numbers of `uname`'s release).
        fn kernel() -> (u32, u32, u32) {
            crate::uring::kernel::parse(&crate::uring::kernel::release().unwrap())
        }

        fn pool<'c>(cx: &'c Context<'_, Job>) -> &'c Rc<Pool> {
            match &cx.buffers.store {
                crate::buf::Store::Uring(pool) => pool,
                crate::buf::Store::Poll(_) => unreachable!("the io_uring path"),
            }
        }

        // Writes `len` bytes of the pattern, starting at `offset` of the stream.
        fn write_pattern(client: &mut TcpStream, offset: &mut u64, len: usize) {
            let bytes: Vec<u8> = (0..len as u64).map(|at| pattern(*offset + at)).collect();
            client.write_all(&bytes).unwrap();
            *offset += len as u64;
        }

        // Waits until the bytes of the pieces the handler holds add up to `total`.
        fn wait_held(server: &Server, total: u64) {
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let held = server.call(0, |probe, _cx| {
                    probe.held.iter().map(|buf| buf.len() as u64).sum::<u64>()
                });
                if held == total {
                    return;
                }
                assert!(Instant::now() < deadline, "held {held} of {total} bytes");
                thread::sleep(Duration::from_millis(1));
            }
        }

        // Whether the piece matches the pattern from `base + start` of the stream.
        fn intact(cx: &Context<'_, Job>, buf: &Buf, base: u64) -> bool {
            let start = base + buf.start as u64;
            cx.bytes(buf)
                .iter()
                .enumerate()
                .all(|(at, &byte)| byte == pattern(start + at as u64))
        }

        // Accepts one connection and arms a receive that holds every piece it receives.
        fn keeping(server: &Server) -> (TcpStream, Sock) {
            let (client, sock) = server.accept();
            server.call(0, move |probe, cx| {
                probe.keep = true;
                cx.recv(sock, 1);
            });
            (client, sock)
        }

        /// INC-1. Defect caught: each small receive uses one buffer. Receiving 8 buffers' worth of 100 B messages
        /// and holding them all, the group holds at most 9 buffers, and the bytes are in order.
        #[test]
        fn small_messages_share_buffers() {
            if !available("small_messages_share_buffers") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "small_messages_share_buffers") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0;
            for _ in 0..8 * BUFFER / 100 {
                write_pattern(&mut client, &mut offset, 100);
                wait_held(&server, offset);
            }
            let (held, pieces, intact) = server.call(0, |probe, cx| {
                // Joining the pieces in the order received gives the stream.
                let mut at = 0u64;
                let intact = probe.held.iter().all(|buf| {
                    let base = at - buf.start as u64;
                    at += buf.len() as u64;
                    intact(cx, buf, base)
                });
                let held = cx.buffer_stats(Group::default()).unwrap().held;
                let pieces = probe.held.len();
                for buf in probe.held.drain(..) {
                    cx.release(buf);
                }
                (held, pieces, intact)
            });
            eprintln!("INC-1: {pieces} pieces in {held} buffers");
            assert!(intact, "the bytes are out of order");
            assert!(held <= 9, "{pieces} pieces held {held} buffers");
            server.stop();
        }

        // The order in which pieces are released: front first, back first, middle first.
        fn orders(n: usize) -> [Vec<usize>; 3] {
            let front: Vec<usize> = (0..n).collect();
            let back = front.iter().rev().copied().collect();
            let mut middle = vec![n / 2];
            middle.extend((0..n).filter(|&at| at != n / 2));
            [front, back, middle]
        }

        /// INC-2. Defect caught: a buffer is returned to the free list before the kernel is done with it, or while
        /// pieces are still held (then whoever takes and writes that buffer overlaps the kernel and the held
        /// pieces).
        ///
        /// One pass fills one buffer with three 1000 B pieces and the rest. After each release it takes one free
        /// buffer, fills it with 0xEE, and holds it.
        /// - Partially used: release all three leading pieces in various orders, then receive the rest. The taken
        ///   buffers stay 0xEE, and the buffer goes to the free list only after the last piece is released.
        /// - After the kernel is done: hold all pieces, then release them one at a time in various orders. The
        ///   bytes of the remaining pieces stay unchanged, and the buffer goes to the free list only after the
        ///   last piece.
        #[test]
        fn a_buffer_returns_after_its_last_piece() {
            if !available("a_buffer_returns_after_its_last_piece") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "a_buffer_returns_after_its_last_piece") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0u64;
            for partial in [true, false] {
                for which in 0..3 {
                    let base = offset;
                    for _ in 0..3 {
                        write_pattern(&mut client, &mut offset, 1000);
                        wait_held(&server, offset - base);
                    }
                    if partial {
                        server.call(0, move |probe, cx| {
                            let pieces = std::mem::take(&mut probe.held);
                            let bid = pieces[0].bid;
                            assert!(pieces.iter().all(|buf| buf.bid == bid), "one buffer");
                            let mut pieces: Vec<Option<Buf>> =
                                pieces.into_iter().map(Some).collect();
                            for at in orders(3)[which].clone() {
                                cx.release(pieces[at].take().unwrap());
                                let mut spare = cx.alloc().unwrap();
                                cx.spare(&mut spare).fill(0xee);
                                spare.fill(BUFFER);
                                probe.kept.push(spare);
                            }
                        });
                    }
                    write_pattern(&mut client, &mut offset, BUFFER - 3000);
                    let held = if partial { BUFFER - 3000 } else { BUFFER } as u64;
                    wait_held(&server, held);
                    server.call(0, move |probe, cx| {
                        let mut pieces: Vec<Option<Buf>> = probe.held.drain(..).map(Some).collect();
                        let bid = pieces[0].as_ref().unwrap().bid;
                        assert_eq!(pool(cx).loc(bid), Loc::Held, "the kernel is done");
                        let order: Vec<usize> = if partial {
                            (0..pieces.len()).collect()
                        } else {
                            orders(pieces.len())[which].clone()
                        };
                        let last = order.len() - 1;
                        for (step, at) in order.into_iter().enumerate() {
                            cx.release(pieces[at].take().unwrap());
                            for buf in pieces.iter().flatten() {
                                assert_eq!(buf.bid, bid, "one buffer");
                                assert!(intact(cx, buf, base), "a held piece changed");
                            }
                            if step < last {
                                assert_eq!(pool(cx).loc(bid), Loc::Held, "step {step}");
                                let mut spare = cx.alloc().unwrap();
                                cx.spare(&mut spare).fill(0xee);
                                spare.fill(BUFFER);
                                probe.kept.push(spare);
                            }
                        }
                        assert_eq!(pool(cx).loc(bid), Loc::Free, "back after the last piece");
                        for spare in probe.kept.drain(..) {
                            assert!(
                                cx.bytes(&spare).iter().all(|&byte| byte == 0xee),
                                "a buffer taken from the pool was written by the kernel"
                            );
                            cx.release(spare);
                        }
                    });
                }
            }
            server.stop();
        }

        /// INC-3. Defect caught: the start or end is miscounted when joining pieces. 16 MiB mixing small and large
        /// writes arrives in order.
        #[test]
        fn a_mixed_stream_arrives_in_order() {
            if !available("a_mixed_stream_arrives_in_order") {
                return;
            }
            const TOTAL: u64 = 16 << 20;
            let server = Server::start(1, false);
            if !inc_on(&server, "a_mixed_stream_arrives_in_order") {
                return server.stop();
            }
            let counts: Arc<Vec<AtomicU64>> = Arc::new(vec![AtomicU64::new(0)]);
            let sink = Arc::clone(&counts);
            let (mut client, sock) = server.accept();
            server.call(0, move |probe, cx| {
                probe.sink = Some(sink);
                cx.recv(sock, 0);
            });
            let mut offset = 0;
            for len in [1, 100, 5000, 70_000, 37, 16_384, 3].into_iter().cycle() {
                let len = len.min((TOTAL - offset) as usize);
                write_pattern(&mut client, &mut offset, len);
                if offset == TOTAL {
                    break;
                }
            }
            let deadline = Instant::now() + TIMEOUT;
            while counts[0].load(Relaxed) < TOTAL {
                assert!(
                    Instant::now() < deadline,
                    "{} bytes",
                    counts[0].load(Relaxed)
                );
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(counts[0].load(Relaxed), TOTAL);
            server.stop();
        }

        /// INC-4. Defect caught: a ring whose receives ended is withdrawn when only a partially used buffer is
        /// left in it (wasting 2 system calls and the remaining space). Also: when the ring is unregistered, the
        /// partially used buffer is sent to the free list regardless of held pieces, or is never taken back.
        /// After the receive ends the buffer stays in the ring, and when the group is removed and its ring
        /// unregistered, the pieces' bytes stay unchanged and the buffer goes to the free list after they are
        /// released.
        #[test]
        fn a_withdrawn_ring_keeps_held_pieces() {
            if !available("a_withdrawn_ring_keeps_held_pieces") {
                return;
            }
            const CANCEL: u64 = 1 << 20;
            let server = Server::start(1, false);
            if !inc_on(&server, "a_withdrawn_ring_keeps_held_pieces") {
                return server.stop();
            }
            let (mut client, sock) = server.accept();
            let group = server.call(0, move |probe, cx| {
                let group = cx.create_group(1).unwrap();
                cx.set_group(sock, group).unwrap();
                probe.keep = true;
                cx.recv(sock, 1);
                group
            });
            let mut offset = 0;
            for _ in 0..2 {
                write_pattern(&mut client, &mut offset, 1000);
                wait_held(&server, offset);
            }
            server.call(0, move |_probe, cx| cx.cancel_recv(sock, CANCEL));
            while !matches!(server.next(), Seen::Done(CANCEL, Ok(()))) {}
            // Even after one more end of round, the partially used buffer stays in the ring.
            server.call(0, |_probe, _cx| ());
            let (bid, bgid, loc) = server.call(0, move |probe, cx| {
                let bid = probe.held[0].bid;
                let bgid = uring_socks(cx).ring().rings.bgid(group);
                (bid, bgid, pool(cx).loc(bid))
            });
            assert_eq!(
                loc,
                Loc::Partial(bgid),
                "a partly used buffer stays in its ring"
            );
            let loc = server.call(0, move |_probe, cx| {
                cx.set_group(sock, Group::default()).unwrap();
                cx.remove_group(group).unwrap();
                pool(cx).loc(bid)
            });
            assert_eq!(
                loc,
                Loc::Held,
                "the released ring's buffer is no longer written"
            );
            // Even after taking and writing other buffers and receiving again, the held pieces are unchanged.
            server.call(0, move |_probe, cx| cx.recv(sock, 2));
            write_pattern(&mut client, &mut offset, 3000);
            wait_held(&server, offset);
            let (intact, loc) = server.call(0, move |probe, cx| {
                let intact = probe.held[..2].iter().all(|buf| intact(cx, buf, 0));
                for buf in probe.held.drain(..2) {
                    cx.release(buf);
                }
                (intact, pool(cx).loc(bid))
            });
            assert!(intact, "a held piece changed");
            assert_eq!(loc, Loc::Free, "back after the last piece");
            server.stop();
        }

        /// INC-5. Defect caught: memory release releases a partially used buffer. Holding pieces, it uses 3
        /// times `KEEP_MIN` and gives it back, and after several windows pass the bytes of the held pieces are
        /// unchanged.
        #[test]
        fn releasing_memory_spares_held_pieces() {
            if !available("releasing_memory_spares_held_pieces") {
                return;
            }
            let server = Server::start(1, false);
            if !inc_on(&server, "releasing_memory_spares_held_pieces") {
                return server.stop();
            }
            let (mut client, _sock) = keeping(&server);
            let mut offset = 0;
            write_pattern(&mut client, &mut offset, 1000);
            wait_held(&server, offset);
            server.call(0, |_probe, cx| {
                let bufs: Vec<Buf> = (0..3 * KEEP_MIN / BUFFER)
                    .map(|_| {
                        let mut buf = cx.alloc().unwrap();
                        cx.spare(&mut buf).fill(0xa5);
                        buf
                    })
                    .collect();
                for buf in bufs {
                    cx.release(buf);
                }
            });
            thread::sleep(Duration::from_millis(1500));
            let (intact, warm, keep_min) = server.call(0, |probe, cx| {
                let free = pool(cx).free_bufs();
                let intact = intact(cx, &probe.held[0], 0);
                (intact, free.warm_bufs(), free.keep_min_bufs())
            });
            assert!(
                warm <= keep_min + 2,
                "memory was not returned: {warm} warm buffers"
            );
            assert!(intact, "a held piece lost its bytes");
            server.stop();
        }
    }
}
