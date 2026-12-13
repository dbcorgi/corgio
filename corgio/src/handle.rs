//! The way into a thread from outside it: one message queue and waker per thread, and the run state.

use crate::builder::Balance;
use crate::poll::listen::{self, Listener};
use mio::net::TcpStream;
use mio::Waker;
use std::error::Error;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;

/// The run state ([`Handle::state`]): the threads run and accept connections.
pub(crate) const RUNNING: u8 = 0;
/// The run state: the threads run but close their listening sockets ([`Handle::stop_listening`]).
pub(crate) const NOT_LISTENING: u8 = 1;
/// The run state: the threads end ([`Handle::stop`]).
pub(crate) const STOPPED: u8 = 2;

/// What goes into a message queue.
pub(crate) enum Mail<M> {
    /// A connection the thread owning the listening socket accepted and handed to this thread. It has not yet been
    /// registered with any Poll.
    Accepted { listener: usize, stream: TcpStream },
    /// A listening socket opened with [`Handle::listen`], for the thread that owns it. It has not yet been
    /// registered with any Poll.
    Listen(Listener),
    /// A request to close the listening socket with this number ([`Handle::close_listener`]), for the thread
    /// that owns it.
    Unlisten(usize),
    /// A message sent with [`Handle::send`].
    Message(M),
}

/// The sending end of one thread's message queue, and the way to wake that thread.
///
/// It has cache lines of its own. Every sender writes a wake flag of the thread it sends to, and without the
/// alignment the flags of neighbouring threads would share a line.
#[repr(align(128))]
pub(crate) struct Remote<M> {
    sender: Sender<Mail<M>>,
    // The mio waker registered with that thread's Poll.
    waker: Waker,
    // Whether a wake for mail is already on its way to that thread: set by the sender that wakes it, cleared by
    // the thread before it takes its mail out ([`Handle::post`], [`Handle::opening_mail`]).
    woken: AtomicBool,
    // Whether a wake for file results is already on its way to that thread: set by the file thread that wakes
    // it, cleared by the thread before it takes the results out ([`Handle::wake_files`],
    // [`Handle::opening_files`]).
    files_woken: AtomicBool,
}

impl<M> Remote<M> {
    pub(crate) fn new(sender: Sender<Mail<M>>, waker: Waker) -> Remote<M> {
        Remote {
            sender,
            waker,
            woken: AtomicBool::new(false),
            files_woken: AtomicBool::new(false),
        }
    }
}

struct Shared<M> {
    remotes: Box<[Remote<M>]>,
    // RUNNING, NOT_LISTENING or STOPPED. It only moves forward in that order.
    state: AtomicU8,
    // The sequence number of connections the runtime placed in turn (every accepted connection except those
    // Handler::place placed).
    accepted: AtomicUsize,
    // Per thread, the number of registered sockets plus the number of accepted connections picked for that thread
    // but not yet put in its socket table.
    // Counted only when a listening socket uses Balance::FewestSources.
    sources: Box<[AtomicUsize]>,
    // Whether `sources` is counted. Set at start and never changed.
    count_sources: bool,
    // The number the next listening socket opened with `Handle::listen` gets. Starts after the sockets given to
    // the Builder and only grows.
    listeners: AtomicUsize,
    // The `listen` backlog of every listening socket.
    backlog: i32,
    // How many times a waker was used, for every thread together.
    #[cfg(test)]
    wakes: AtomicUsize,
}

/// A handle that sends messages to the runtime's threads, opens and closes listening sockets, and stops the
/// runtime.
///
/// It can be cloned and moved to any thread. It can also be used from threads outside the runtime.
/// Obtained from [`Runtime::handle`](crate::Runtime::handle) or [`Context::handle`](crate::Context::handle).
pub struct Handle<M> {
    shared: Arc<Shared<M>>,
}

impl<M> Handle<M> {
    /// `listeners` is how many listening sockets the Builder was given, `backlog` their `listen` backlog, and
    /// `count_sources` whether one of them places connections by socket count.
    pub(crate) fn new(
        remotes: Vec<Remote<M>>,
        listeners: usize,
        backlog: i32,
        count_sources: bool,
    ) -> Handle<M> {
        let sources = remotes.iter().map(|_| AtomicUsize::new(0)).collect();
        Handle {
            shared: Arc::new(Shared {
                remotes: remotes.into_boxed_slice(),
                state: AtomicU8::new(RUNNING),
                accepted: AtomicUsize::new(0),
                sources,
                count_sources,
                listeners: AtomicUsize::new(listeners),
                backlog,
                #[cfg(test)]
                wakes: AtomicUsize::new(0),
            }),
        }
    }

    /// The number of threads in the runtime.
    pub fn threads(&self) -> usize {
        self.shared.remotes.len()
    }

    /// Sends a message to thread `thread`. That thread's [`Handler::message`](crate::Handler::message) is called
    /// exactly once per message. Messages from the same sender to the same thread arrive in the order sent.
    ///
    /// Does not wait. The message queue has no upper bound, so messages pile up if they are sent faster than the
    /// receiving thread processes them.
    ///
    /// # Errors
    ///
    /// If that thread has already ended (the runtime has stopped), returns the message in a [`SendError`].
    ///
    /// # Panics
    ///
    /// Panics if `thread` is [`threads`](Handle::threads) or more. Also panics if the thread cannot be woken
    /// (which happens only when the OS resource the waker uses is broken). The message stays in the queue, and
    /// the next send to that thread tries the wake again.
    pub fn send(&self, thread: usize, message: M) -> Result<(), SendError<M>> {
        // What comes back is the very message just being put in.
        if let Err(Mail::Message(message)) = self.post(thread, Mail::Message(message)) {
            return Err(SendError(message));
        }
        Ok(())
    }

    /// Tells every thread to stop. It may be called more than once.
    ///
    /// A thread checks for stop only right after returning from Poll. So each thread ends at a different
    /// time.
    ///
    /// - A thread sleeping in Poll wakes up and ends without calling the handler again.
    /// - A thread in the middle of an event loop cycle finishes that cycle. The remaining events of the event
    ///   batch already received, the messages and handed-over connections in the message queue (up to the
    ///   per-cycle limit), and a turn requested at that time may still be delivered to the handler after this
    ///   call returns. The thread ends when that cycle is over.
    /// - A thread that has not yet created its handler ends right after creating it.
    ///
    /// Any other remaining events, turns, messages, and timers are discarded. For a message sent after this call,
    /// [`send`](Handle::send) may succeed if the receiving thread has not ended yet, but the message may still not
    /// be delivered.
    /// When a thread ends, its handler is dropped. To wait for the threads to end, use
    /// [`Runtime::join`](crate::Runtime::join).
    ///
    /// The runtime does not wait for connections to finish before the threads end. To stop without cutting
    /// connections, call [`stop_listening`](Handle::stop_listening) first, let the handlers finish their
    /// connections, and call this last.
    ///
    /// # Panics
    ///
    /// Panics if a thread cannot be woken (which happens only when the OS resource the waker uses is broken).
    /// Every thread is woken before the panic, so a broken waker of one thread does not keep the others from
    /// ending.
    pub fn stop(&self) {
        if self.shared.state.swap(STOPPED, Ordering::Release) != STOPPED {
            // Every thread is woken even if one wake fails: a thread left asleep would keep the runtime from
            // ending. The first failure is raised after the others were tried.
            let mut failure = None;
            for thread in 0..self.threads() {
                if let Err(error) = self.wake(thread) {
                    failure = failure.or(Some(error));
                }
            }
            if let Some(error) = failure {
                panic!("failed to wake an event-loop thread: {error}");
            }
        }
    }

    /// Tells every thread to close the listening sockets it owns. From then on the OS refuses new connections to
    /// those addresses. It cannot be undone: [`listen`](Handle::listen) fails from then on, and
    /// [`Runtime::local_addrs`](crate::Runtime::local_addrs) keeps returning the addresses. Calling it again, or
    /// after [`stop`](Handle::stop), does nothing.
    ///
    /// A thread checks for this request only right after returning from Poll, so each thread closes its listening
    /// sockets at a different time, and accepts may still happen until then. A socket [`listen`](Handle::listen)
    /// returned that its owning thread has not yet taken from its message queue is closed when that thread
    /// takes it; until then the kernel still completes connections to it, and they are closed with it.
    ///
    /// - Connections the runtime already accepted are not touched. That includes a connection one thread
    ///   accepted and is handing to another thread as a message: it is delivered as usual. Messages from
    ///   different senders are not ordered with each other ([`send`](Handle::send)), so
    ///   [`Handler::accepted`](crate::Handler::accepted) can still be called after this call returns, and even
    ///   after the thread received a message the application sent after this call. A handler that is finishing
    ///   its connections closes such a connection right away.
    /// - Connections the kernel had completed but the runtime had not accepted yet are closed together with the
    ///   listening socket, so those clients see their connection fail or be reset.
    ///
    /// To stop without cutting connections: call this, tell every thread to finish its connections (with a
    /// message), wait for the threads' answers, and then call [`stop`](Handle::stop). The runtime itself does not
    /// wait for anything at `stop`.
    ///
    /// # Panics
    ///
    /// Panics if a thread cannot be woken (which happens only when the OS resource the waker uses is broken).
    pub fn stop_listening(&self) {
        if self
            .shared
            .state
            .compare_exchange(RUNNING, NOT_LISTENING, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            for thread in 0..self.threads() {
                self.wake(thread)
                    .expect("failed to wake an event-loop thread");
            }
        }
    }

    /// The run state: [`RUNNING`], [`NOT_LISTENING`] or [`STOPPED`].
    pub(crate) fn state(&self) -> u8 {
        self.shared.state.load(Ordering::Acquire)
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.state() == STOPPED
    }

    /// Opens a listening socket on `addr` while the runtime runs, placing its connections by `balance`. The
    /// backlog is the one set with [`Builder::listen_backlog`](crate::Builder::listen_backlog). Returns the
    /// socket's number and the address it is bound to, which tells the port the OS chose when `addr` has port 0.
    ///
    /// The socket is bound here, on the calling thread, so an error such as an address in use is returned here.
    /// Accepting starts when thread `number % thread count`, which owns the socket, takes it from its message
    /// queue. Its connections arrive in [`Handler::accepted`](crate::Handler::accepted) with this number, like
    /// those of a socket given to the [`Builder`](crate::Builder). If the owning thread cannot register the
    /// socket with its Poll, it closes the socket and reports the error to its
    /// [`Handler::accept_error`](crate::Handler::accept_error).
    ///
    /// Numbers continue after the sockets given to the `Builder` and are never used again, so a connection
    /// accepted on a socket that was closed since still arrives with that socket's number.
    /// [`Runtime::local_addrs`](crate::Runtime::local_addrs) lists only the sockets given to the `Builder`.
    ///
    /// [`stop_listening`](Handle::stop_listening) closes a socket opened here like the others.
    ///
    /// # Errors
    ///
    /// - The error of making, binding, or listening on the socket.
    /// - `InvalidInput` for [`Balance::FewestSources`] when no listening socket given to the `Builder` uses that
    ///   balance: sockets are counted only when the runtime started with one.
    /// - An error of kind `Other` after [`stop_listening`](Handle::stop_listening) or [`stop`](Handle::stop).
    ///
    /// # Panics
    ///
    /// Panics if the owning thread cannot be woken (which happens only when the OS resource the waker uses is
    /// broken).
    pub fn listen(&self, addr: SocketAddr, balance: Balance) -> io::Result<(usize, SocketAddr)> {
        if self.state() != RUNNING {
            return Err(not_listening());
        }
        if balance == Balance::FewestSources && !self.shared.count_sources {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Balance::FewestSources needs a listening socket with that balance given to the Builder",
            ));
        }
        let number = self.shared.listeners.fetch_add(1, Ordering::Relaxed);
        // The number is part of the socket's Poll token, which has 32 bits for it and keeps the largest value
        // for the waker.
        if number >= u32::MAX as usize {
            return Err(io::Error::other("listening socket numbers are used up"));
        }
        let listener = Listener::bind(number, addr, balance, self.shared.backlog)?;
        let local_addr = listener.local_addr()?;
        let home = listen::home(number, self.threads());
        // The owning thread has ended only when the runtime stopped; the socket comes back and is closed here.
        self.post(home, Mail::Listen(listener))
            .map_err(|_| not_listening())?;
        Ok((number, local_addr))
    }

    /// Closes listening socket `listener`, whether it was given to the [`Builder`](crate::Builder) or opened
    /// with [`listen`](Handle::listen). The thread that owns the socket closes it when it takes the request from
    /// its message queue; accepts on it may still happen until then. A request made after `listen` returned the
    /// number is taken after that socket.
    ///
    /// What happens to connections is what [`stop_listening`](Handle::stop_listening) does, for this one socket:
    /// connections already accepted are not touched, including one being handed to another thread, and
    /// connections the kernel had completed but the runtime had not accepted yet are closed with the socket.
    ///
    /// A number that is already closed or was never given does nothing.
    ///
    /// # Panics
    ///
    /// Panics if the owning thread cannot be woken (which happens only when the OS resource the waker uses is
    /// broken).
    pub fn close_listener(&self, listener: usize) {
        let home = listen::home(listener, self.threads());
        // The owning thread has ended only when the runtime stopped, and then the socket is closed already.
        let _ = self.post(home, Mail::Unlisten(listener));
    }

    /// Puts in a message and makes sure that thread wakes for it. If that thread has already ended, returns the
    /// message.
    ///
    /// A wake is a system call, and one wake is enough for all the mail a thread finds when it opens its queue.
    /// So only the sender that finds `woken` off wakes the thread; the senders after it, until the thread turns
    /// the flag off again in [`opening_mail`](Handle::opening_mail), only put their mail in. A burst of
    /// connections handed to one thread, or of messages sent to it, costs one wake instead of one each.
    ///
    /// The order on both sides is what keeps mail from being stranded. This side puts the mail in first and
    /// touches the flag second. The thread turns the flag off first and takes the mail out second. So for every
    /// piece of mail, either its sender touched the flag before the thread turned it off, and then the thread's
    /// taking-out, which comes after, finds the mail; or it touched the flag after, found it off, and woke the
    /// thread. Both sides use `swap`, a read and a write in one step: each `swap` sees the one before it, so the
    /// thread that turns the flag off also sees the mail put in before the swaps it follows.
    pub(crate) fn post(&self, thread: usize, mail: Mail<M>) -> Result<(), Mail<M>> {
        let remote = &self.shared.remotes[thread];
        remote.sender.send(mail).map_err(|error| error.0)?;
        if !remote.woken.swap(true, Ordering::AcqRel) {
            if let Err(error) = self.wake(thread) {
                // The flag was turned on for a wake that did not happen. Turning it back off lets the next
                // sender wake the thread instead of trusting this wake.
                remote.woken.swap(false, Ordering::AcqRel);
                panic!("failed to wake an event-loop thread: {error}");
            }
        }
        Ok(())
    }

    /// Thread `thread` is about to take the mail out of its queue. Called by that thread, before the first
    /// `try_recv`. Mail put in from now on wakes the thread again ([`post`](Handle::post)); if the thread already
    /// took that mail out in this pass, the wake finds the queue empty, which costs one round and nothing else.
    ///
    /// Returns the flag's previous value: `true` if a wake for mail was on its way, `false` if none was. After
    /// `false`, mail put in from now on wakes the thread again, so a caller with no other reason to look can
    /// skip the queue.
    pub(crate) fn opening_mail(&self, thread: usize) -> bool {
        self.shared.remotes[thread]
            .woken
            .swap(false, Ordering::AcqRel)
    }

    /// Puts a file result in its queue and makes sure that thread wakes for it.
    ///
    /// A wake is a system call, and one wake is enough for all the file results a thread finds when it takes
    /// them out. So only the file thread that finds `files_woken` off wakes the thread; the results reported
    /// after it, until the thread turns the flag off again in
    /// [`opening_files`](Handle::opening_files), only go into the queue.
    ///
    /// The order on both sides is what keeps results from being stranded. The file thread puts the result in
    /// first and touches the flag second. The loop thread turns the flag off first and takes the results out
    /// second. So for every result, either the file thread touched the flag before the loop thread turned it
    /// off, and then the loop thread's taking-out, which comes after, finds the result; or it touched the flag
    /// after, found it off, and woke the thread. Both sides use `swap`, a read and a write in one step: each
    /// `swap` sees the one before it, so the thread that turns the flag off also sees the results put in before
    /// the swaps it follows.
    pub(crate) fn wake_files(&self, thread: usize) {
        let remote = &self.shared.remotes[thread];
        if !remote.files_woken.swap(true, Ordering::AcqRel) {
            if let Err(error) = self.wake(thread) {
                // The flag was turned on for a wake that did not happen. Turning it back off lets the next
                // result wake the thread instead of trusting this wake.
                remote.files_woken.swap(false, Ordering::AcqRel);
                panic!("failed to wake an event-loop thread: {error}");
            }
        }
    }

    /// Thread `thread` is about to take the file results out of their queue. Called by that thread, before it
    /// takes them out. Results put in from now on wake the thread again ([`wake_files`](Handle::wake_files));
    /// if the thread already took those results out in this pass, the wake finds the queue empty, which costs
    /// one round and nothing else.
    ///
    /// Returns the flag's previous value: `true` if a wake for file results was on its way, `false` if none was.
    /// After `false`, results put in from now on wake the thread again, so a caller with no other reason to look
    /// can skip the result queue.
    pub(crate) fn opening_files(&self, thread: usize) -> bool {
        self.shared.remotes[thread]
            .files_woken
            .swap(false, Ordering::AcqRel)
    }

    /// How many times a waker was used so far, for every thread together.
    #[cfg(test)]
    pub(crate) fn wakes(&self) -> usize {
        self.shared.wakes.load(Ordering::Relaxed)
    }

    /// Draws the next sequence number of connections the runtime places in turn. Starts at 0.
    pub(crate) fn next_accepted(&self) -> usize {
        self.shared.accepted.fetch_add(1, Ordering::Relaxed)
    }

    /// The socket count per thread ([`Balance::FewestSources`](crate::Balance::FewestSources)). The index is the
    /// thread number.
    pub(crate) fn sources(&self) -> &[AtomicUsize] {
        &self.shared.sources
    }

    /// Adds one to the socket count of thread `thread`.
    pub(crate) fn add_source(&self, thread: usize) {
        self.shared.sources[thread].fetch_add(1, Ordering::Relaxed);
    }

    /// Subtracts one from the socket count of thread `thread`.
    pub(crate) fn remove_source(&self, thread: usize) {
        self.shared.sources[thread].fetch_sub(1, Ordering::Relaxed);
    }

    /// Wakes thread `thread`. The caller decides what a failure means: [`stop`](Handle::stop) raises the first
    /// one after waking every thread, and the others raise it right away.
    fn wake(&self, thread: usize) -> io::Result<()> {
        #[cfg(test)]
        self.shared.wakes.fetch_add(1, Ordering::Relaxed);
        // The waker writes to an eventfd, triggers a kqueue user event, or posts one completion to a Windows
        // completion port, so a failure means that fd or handle is broken. Ignoring it could leave the thread
        // never waking, so it is returned and surfaced by the caller.
        self.shared.remotes[thread].waker.wake()
    }
}

impl<M> Clone for Handle<M> {
    fn clone(&self) -> Handle<M> {
        Handle {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<M> fmt::Debug for Handle<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("threads", &self.threads())
            .field("stopped", &self.is_stopped())
            .finish()
    }
}

/// The error of [`Handle::listen`] once the runtime closed its listening sockets or stopped.
fn not_listening() -> io::Error {
    io::Error::other("the runtime no longer listens")
}

/// The error returned when [`Handle::send`] fails. It means the receiving thread has already ended, and it
/// holds the message that could not be sent.
pub struct SendError<M>(pub M);

impl<M> fmt::Debug for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SendError").finish_non_exhaustive()
    }
}

impl<M> fmt::Display for SendError<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("sending to an event-loop thread that has stopped")
    }
}

impl<M> Error for SendError<M> {}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send_sync<T: Send + Sync>() {}

    // A handle that sends messages carrying sockets must be movable between threads and usable from them together.
    #[test]
    fn handle_is_send_and_sync() {
        assert_send_sync::<Handle<std::net::TcpStream>>();
    }

    // The run state only moves forward: asking to stop listening again keeps it, and asking after stop does not
    // bring a stopped runtime back. A handle with no threads has nothing to wake, so only the state is seen.
    #[test]
    fn run_state_only_moves_forward() {
        let handle = Handle::<()>::new(Vec::new(), 0, 0, false);
        assert_eq!(handle.state(), RUNNING);
        handle.stop_listening();
        handle.stop_listening();
        assert_eq!(handle.state(), NOT_LISTENING);
        handle.stop();
        handle.stop_listening();
        assert_eq!(handle.state(), STOPPED);
    }
}
