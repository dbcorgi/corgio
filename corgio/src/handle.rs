//! The way into a thread from outside it: one message queue and waker per thread, and the run state.

use crate::builder::Balance;
use crate::poll::listen::{self, Listener};
use mio::net::TcpStream;
use mio::Waker;
use std::error::Error;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;

// How many of the next wakes on this thread to fail, for the tests that make a wake fail ([`Handle::wake`]).
#[cfg(test)]
thread_local! {
    pub(crate) static WAKE_FAULTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The run state ([`Handle::state`]): the threads run and accept connections.
pub(crate) const RUNNING: u8 = 0;
/// The run state: the threads run but close their listening sockets ([`Handle::stop_listening`]).
pub(crate) const NOT_LISTENING: u8 = 1;
/// The run state: the threads end ([`Handle::stop`]).
pub(crate) const STOPPED: u8 = 2;

// What a queue needs from the loop thread ([`Remote`]). Senders set [`CHECK`] or [`RETRY`], and the loop thread
// sets [`IDLE`] when it takes the queue.
//
// - [`IDLE`]: the loop thread has nothing to take from this queue.
// - [`CHECK`]: the loop thread must read this queue on its next check. The wake that asked for it either got
//   through or is on its way, so a sender that finds this state only puts its item in.
// - [`RETRY`]: the loop thread must read this queue on its next check, but the last wake for it failed. The next
//   sender wakes the thread again.
const IDLE: u8 = 0;
const CHECK: u8 = 1;
const RETRY: u8 = 2;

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
/// It has cache lines of its own. Every sender writes a queue state of the thread it sends to, and without the
/// alignment the states of neighbouring threads would share a line.
#[repr(align(128))]
pub(crate) struct Remote<M> {
    sender: Sender<Mail<M>>,
    // The mio waker registered with that thread's Poll.
    waker: Waker,
    // What the mail queue needs from the loop thread ([`IDLE`], [`CHECK`], or [`RETRY`]).
    mail_state: AtomicU8,
    // What the file result queue needs from the loop thread ([`IDLE`], [`CHECK`], or [`RETRY`]).
    files_state: AtomicU8,
    // A coalesced turn for an application-owned queue.
    turn_state: AtomicU8,
}

impl<M> Remote<M> {
    pub(crate) fn new(sender: Sender<Mail<M>>, waker: Waker) -> Remote<M> {
        Remote {
            sender,
            waker,
            mail_state: AtomicU8::new(IDLE),
            files_state: AtomicU8::new(IDLE),
            turn_state: AtomicU8::new(IDLE),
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

    /// Request an `after_completions` callback on a worker without posting a message.
    /// Concurrent requests may share one callback. Publish the work before calling
    /// this method and drain it in the callback, requesting a local turn for leftovers.
    /// Stopping the runtime can preempt delivery even after a successful wake.
    ///
    /// Returns an error for an invalid index, a stopped runtime or a failed OS wake.
    pub fn request_turn(&self, thread: usize) -> io::Result<()> {
        let remote = self
            .shared
            .remotes
            .get(thread)
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if self.is_stopped() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.notify(thread, &remote.turn_state)
    }

    pub(crate) fn take_remote_turn(&self, thread: usize) -> bool {
        let state = &self.shared.remotes[thread].turn_state;
        // Only this worker clears the flag. Avoid a cache-line write on ordinary mail wakes.
        state.load(Ordering::Acquire) != IDLE && state.swap(IDLE, Ordering::AcqRel) != IDLE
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
    /// A wake is tried for every thread before the panic is raised with the first error, so a broken waker of one
    /// thread does not keep the others from ending. Calling it again afterwards does not wake again: the runtime
    /// is stopped already.
    pub fn stop(&self) {
        if self.shared.state.swap(STOPPED, Ordering::Release) != STOPPED {
            // A wake is tried for every thread even if one fails: a thread left asleep would keep the runtime
            // from ending. The first failure is raised after the others were tried.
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
    /// A wake is tried for every thread before the panic is raised with the first error, so a broken waker of one
    /// thread does not keep the others from being woken. Calling it again afterwards does not wake again: the
    /// request to stop listening is made already.
    pub fn stop_listening(&self) {
        if self
            .shared
            .state
            .compare_exchange(RUNNING, NOT_LISTENING, Ordering::Release, Ordering::Relaxed)
            .is_ok()
        {
            // A wake is tried for every thread even if one fails: a thread left asleep would keep accepting on
            // the sockets it owns. The first error is raised after the others were tried.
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
    /// So only the sender that finds the queue [`IDLE`] or [`RETRY`] wakes the thread; the senders after it, until
    /// the thread takes the queue out again in [`opening_mail`](Handle::opening_mail), only put their mail in. A
    /// burst of connections handed to one thread, or of messages sent to it, costs one wake instead of one each.
    ///
    /// The order on both sides is what keeps mail from being stranded. This side puts the mail in first and
    /// touches the state second. The thread turns the state [`IDLE`] first and takes the mail out second. So for
    /// every piece of mail, either its sender swapped the state before the thread turned it [`IDLE`], and then the
    /// thread's taking-out, which comes after, finds the mail; or it swapped the state after, found it [`IDLE`] or
    /// [`RETRY`], and woke the thread. Both sides use `swap`, a read and a write in one step: each `swap` sees the
    /// one before it, so the thread that turns the state [`IDLE`] also sees the mail put in before the swaps it
    /// follows.
    ///
    /// A wake that fails leaves the state [`RETRY`] ([`notify`](Handle::notify)): the mail stays in the queue, and
    /// the next sender wakes the thread again. The thread also finds this mail when it reads the queue for another
    /// reason.
    ///
    /// # Panics
    ///
    /// Panics if the thread cannot be woken (which happens only when the OS resource the waker uses is broken).
    /// The message stays in the queue, and the next send to that thread tries the wake again.
    pub(crate) fn post(&self, thread: usize, mail: Mail<M>) -> Result<(), Mail<M>> {
        let remote = &self.shared.remotes[thread];
        remote.sender.send(mail).map_err(|error| error.0)?;
        if let Err(error) = self.notify(thread, &remote.mail_state) {
            panic!("failed to wake an event-loop thread: {error}");
        }
        Ok(())
    }

    /// Makes sure thread `thread` wakes for what a sender put in its queue. `state` is that queue's state
    /// ([`Remote`]): the caller has put the item in, and this marks the queue as needing a check and wakes the
    /// thread when no check is already on its way.
    ///
    /// [`CHECK`] means the loop thread must read the queue on its next check, and a wake for it got through or is
    /// on its way. [`RETRY`] means the same check is needed, but the last wake failed, so this sender wakes again
    /// even though the queue is already marked. Neither state means that a wake will arrive: the loop thread may
    /// already be checking, and a failed wake only turns [`CHECK`] into [`RETRY`] for later senders.
    ///
    /// A successful wake writes nothing after its `swap`: a store here could erase a failure another sender
    /// recorded after it and leave that sender's item asleep. A failure stores [`RETRY`] even if the loop thread
    /// or another sender changed the state meanwhile: a loop thread that turned it [`IDLE`] only makes the next
    /// check happen once more, and another sender's [`CHECK`] also means the loop thread must read the queue, so
    /// neither becomes a missed check. If no sender comes after the failure, nothing wakes the thread again; a
    /// wake fails only when the OS resource the waker uses is broken, which retrying the same handle cannot fix.
    fn notify(&self, thread: usize, state: &AtomicU8) -> io::Result<()> {
        let previous = state.swap(CHECK, Ordering::AcqRel);
        if previous != CHECK {
            if let Err(error) = self.wake(thread) {
                state.store(RETRY, Ordering::Release);
                return Err(error);
            }
        }
        Ok(())
    }

    /// Thread `thread` is about to take the mail out of its queue. Called by that thread, before the first
    /// `try_recv`. Mail put in from now on wakes the thread again ([`post`](Handle::post)); if the thread already
    /// took that mail out in this pass, the wake finds the queue empty, which costs one round and nothing else.
    ///
    /// Returns `true` if the queue said the thread must check it ([`CHECK`] or [`RETRY`]), `false` if it was
    /// [`IDLE`]. After `false`, mail put in from now on wakes the thread again, so a caller with no other reason
    /// to look can skip the queue.
    pub(crate) fn opening_mail(&self, thread: usize) -> bool {
        self.shared.remotes[thread]
            .mail_state
            .swap(IDLE, Ordering::AcqRel)
            != IDLE
    }

    /// Puts a file result in its queue and makes sure that thread wakes for it.
    ///
    /// A wake is a system call, and one wake is enough for all the file results a thread finds when it takes
    /// them out. So only the file thread that finds the queue [`IDLE`] or [`RETRY`] wakes the loop thread; the
    /// results reported after it, until the loop thread takes the queue out again in
    /// [`opening_files`](Handle::opening_files), only go into the queue.
    ///
    /// The order on both sides is what keeps results from being stranded. The file thread puts the result in
    /// first and touches the state second. The loop thread turns the state [`IDLE`] first and takes the results
    /// out second. So for every result, either the file thread swapped the state before the loop thread turned it
    /// [`IDLE`], and then the loop thread's taking-out, which comes after, finds the result; or it swapped the
    /// state after, found it [`IDLE`] or [`RETRY`], and woke the loop thread. Both sides use `swap`, a read and a
    /// write in one step: each `swap` sees the one before it, so the thread that turns the state [`IDLE`] also
    /// sees the results put in before the swaps it follows.
    ///
    /// A wake that fails does not panic here: the result stays in the queue, the state becomes [`RETRY`]
    /// ([`notify`](Handle::notify)), and the next result tries the wake again. The file thread is the only one
    /// that reports results, so a panic here would kill it and leave every later result unserved. The failure does
    /// not by itself keep this result from being taken: a loop thread that is already going to read the file
    /// queue (for an earlier wake, or for results it still holds) takes it too. The next result is only the next
    /// chance to wake the loop thread, not the only way it can learn of this one.
    pub(crate) fn wake_files(&self, thread: usize) {
        let remote = &self.shared.remotes[thread];
        // A file thread must not die: it is the only one that reports results. The state stays RETRY, so the next
        // result wakes the thread again.
        let _ = self.notify(thread, &remote.files_state);
    }

    /// Thread `thread` is about to take the file results out of their queue. Called by that thread, before it
    /// takes them out. Results put in from now on wake the thread again ([`wake_files`](Handle::wake_files));
    /// if the thread already took those results out in this pass, the wake finds the queue empty, which costs
    /// one round and nothing else.
    ///
    /// Returns `true` if the queue said the thread must check it ([`CHECK`] or [`RETRY`]), `false` if it was
    /// [`IDLE`]. After `false`, results put in from now on wake the thread again, so a caller with no other reason
    /// to look can skip the result queue.
    pub(crate) fn opening_files(&self, thread: usize) -> bool {
        self.shared.remotes[thread]
            .files_state
            .swap(IDLE, Ordering::AcqRel)
            != IDLE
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

    /// Wakes thread `thread`. The caller decides what a failure means: [`stop`](Handle::stop) and
    /// [`stop_listening`](Handle::stop_listening) raise the first one after trying every thread,
    /// [`post`](Handle::post) raises it right away, and [`wake_files`](Handle::wake_files) leaves it to the next
    /// result.
    fn wake(&self, thread: usize) -> io::Result<()> {
        #[cfg(test)]
        if WAKE_FAULTS.with(|faults| faults.get()) > 0 {
            WAKE_FAULTS.with(|faults| faults.set(faults.get() - 1));
            return Err(io::Error::other("injected wake failure"));
        }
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

    // A handle with one thread whose waker is never polled: these tests only look at the queue states and the
    // wake count, so no event loop runs and nothing depends on timing.
    fn one_thread_handle() -> (Handle<()>, crate::poll::wait::Seat<()>) {
        let (seat, remote) = crate::poll::wait::seat().expect("a seat");
        (Handle::new(vec![remote], 0, 0, false), seat)
    }

    // A handle that sends messages carrying sockets must be movable between threads and usable from them together.
    #[test]
    fn handle_is_send_and_sync() {
        assert_send_sync::<Handle<std::net::TcpStream>>();
    }

    #[test]
    fn remote_turns_coalesce_retry_and_rearm() {
        let (h, _seat) = one_thread_handle();
        assert!(h.request_turn(1).is_err());
        WAKE_FAULTS.with(|faults| faults.set(1));
        assert!(h.request_turn(0).is_err());
        let before = h.wakes();
        h.request_turn(0).unwrap();
        h.request_turn(0).unwrap();
        assert_eq!(h.wakes(), before + 1);
        assert!(h.take_remote_turn(0));
        assert!(!h.take_remote_turn(0));
        h.request_turn(0).unwrap();
        assert_eq!(h.wakes(), before + 2);
        assert!(!h.opening_mail(0));
        h.stop();
        assert!(h.request_turn(0).is_err());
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

    /// Catches a failed wake that turns its queue state off: the mail is still in the queue, so the state must
    /// stay marked for a check, and a late failure must not clear the state a later sender set.
    #[test]
    fn a_failed_wake_leaves_the_queue_marked() {
        let (handle, _seat) = one_thread_handle();
        WAKE_FAULTS.with(|faults| faults.set(1));
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = handle.send(0, ());
        }));
        assert!(failed.is_err(), "send must panic when the wake fails");
        assert_eq!(
            handle.shared.remotes[0].mail_state.load(Ordering::Acquire),
            RETRY,
            "a failed wake must leave the queue marked for retry"
        );
        assert!(
            handle.opening_mail(0),
            "a failed wake must not clear the queue state"
        );
    }

    /// Catches a failed wake whose RETRY is dropped: the next send would trust the CHECK that came with the
    /// failed wake and leave its message asleep. It must wake once, and the send after that must not.
    #[test]
    fn the_next_post_wakes_after_a_failed_wake() {
        let (handle, _seat) = one_thread_handle();
        WAKE_FAULTS.with(|faults| faults.set(1));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = handle.send(0, ());
        }));
        let before = handle.wakes();
        handle.send(0, ()).expect("the thread has not stopped");
        assert_eq!(
            handle.wakes(),
            before + 1,
            "the send after a failed wake must wake the thread again"
        );
        let after_wake = handle.wakes();
        handle.send(0, ()).expect("the thread has not stopped");
        assert_eq!(
            handle.wakes(),
            after_wake,
            "the wake already on its way is enough"
        );
    }

    /// Catches a `wake_files` that panics (killing the only thread that reports results) or turns its state off,
    /// instead of recording RETRY for the next result to retry.
    #[test]
    fn a_failed_file_wake_does_not_panic_and_is_retried() {
        let (handle, _seat) = one_thread_handle();
        WAKE_FAULTS.with(|faults| faults.set(1));
        handle.wake_files(0);
        // Read the state without turning it IDLE: doing so here would hide a wake that cleared it and leave the
        // retry check below testing a state this test cleared itself.
        assert_eq!(
            handle.shared.remotes[0].files_state.load(Ordering::Acquire),
            RETRY,
            "a failed wake must leave the queue marked for retry"
        );
        let before = handle.wakes();
        handle.wake_files(0);
        assert_eq!(
            handle.wakes(),
            before + 1,
            "the result after a failed wake must wake the thread again"
        );
        let after_wake = handle.wakes();
        handle.wake_files(0);
        assert_eq!(
            handle.wakes(),
            after_wake,
            "the wake already on its way is enough"
        );
        assert!(
            handle.opening_files(0),
            "the successful wake must leave the queue marked"
        );
    }

    /// Catches a successful wake writing after its swap and clearing a failure another sender recorded after it:
    /// the next sender then trusts a CHECK that came with no wake, and the mail waits.
    #[test]
    fn a_successful_wake_does_not_clear_a_later_failure() {
        let (handle, _seat) = one_thread_handle();
        // (1) The loop thread takes the queue, so it has no reason to look again.
        assert!(!handle.opening_mail(0));
        // (2) B's wake fails: the state must say the next sender has to wake again.
        WAKE_FAULTS.with(|faults| faults.set(1));
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = handle.send(0, ());
        }));
        assert_eq!(
            handle.shared.remotes[0].mail_state.load(Ordering::Acquire),
            RETRY,
            "a failed wake must leave the queue marked for retry"
        );
        // (3) A sender whose earlier wake succeeded resumes here. It writes nothing after its swap, so there is no
        // state to clear: the state is still RETRY.
        // (4) C's send must wake the thread again.
        let before = handle.wakes();
        handle.send(0, ()).expect("the thread has not stopped");
        assert_eq!(
            handle.wakes(),
            before + 1,
            "a successful wake must not clear a later sender's failure"
        );
    }
}
