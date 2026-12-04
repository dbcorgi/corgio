//! The way into a thread from outside it: one message queue and waker per thread, and the stop flag.

use mio::net::TcpStream;
use mio::Waker;
use std::error::Error;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;

/// What goes into a message queue.
pub(crate) enum Mail<M> {
    /// A connection the thread owning the listening socket accepted and handed to this thread. It has not yet been
    /// registered with any Poll.
    /// Not used on the io_uring path, where each thread accepts on its own listening socket.
    Accepted { listener: usize, stream: TcpStream },
    /// A message sent with [`Handle::send`].
    Message(M),
}

/// The sending end of one thread's message queue, and the way to wake that thread.
pub(crate) struct Remote<M> {
    pub(crate) sender: Sender<Mail<M>>,
    pub(crate) waker: Wake,
}

/// The way to wake a sleeping thread.
pub(crate) enum Wake {
    /// The mio waker registered with that thread's Poll.
    Mio(Waker),
    /// The io_uring path: the eventfd on which that thread keeps a `Read` armed in its ring.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    EventFd(std::os::fd::OwnedFd),
}

impl Wake {
    /// Wakes that thread.
    pub(crate) fn wake(&self) -> io::Result<()> {
        match self {
            Wake::Mio(waker) => waker.wake(),
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Wake::EventFd(fd) => crate::uring::wake(fd),
        }
    }
}

struct Shared<M> {
    remotes: Box<[Remote<M>]>,
    stopped: AtomicBool,
    // The sequence number of connections the runtime accepted.
    accepted: AtomicUsize,
    // Per thread, the number of registered sockets plus the number of connections sent to that thread but not yet
    // delivered to the handler.
    // Counted only with Balance::FewestSources.
    sources: Box<[AtomicUsize]>,
}

/// A handle that sends messages to the runtime's threads and stops the runtime.
///
/// It can be cloned and moved to any thread. It can also be used from threads outside the runtime.
/// Obtained from [`Runtime::handle`](crate::Runtime::handle) or [`Context::handle`](crate::Context::handle).
pub struct Handle<M> {
    shared: Arc<Shared<M>>,
}

impl<M> Handle<M> {
    pub(crate) fn new(remotes: Vec<Remote<M>>) -> Handle<M> {
        let sources = remotes.iter().map(|_| AtomicUsize::new(0)).collect();
        Handle {
            shared: Arc::new(Shared {
                remotes: remotes.into_boxed_slice(),
                stopped: AtomicBool::new(false),
                accepted: AtomicUsize::new(0),
                sources,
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
    /// (which happens only when the OS resource the waker uses is broken).
    pub fn send(&self, thread: usize, message: M) -> Result<(), SendError<M>> {
        // What comes back is the very message just being put in.
        if let Err(Mail::Message(message)) = self.post(thread, Mail::Message(message)) {
            return Err(SendError(message));
        }
        Ok(())
    }

    /// Tells every thread to stop. It may be called more than once.
    ///
    /// A thread checks the stop flag only right after returning from Poll. So each thread ends at a different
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
    /// # Panics
    ///
    /// Panics if a thread cannot be woken (which happens only when the OS resource the waker uses is broken).
    pub fn stop(&self) {
        if !self.shared.stopped.swap(true, Ordering::Release) {
            for thread in 0..self.threads() {
                self.wake(thread);
            }
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.shared.stopped.load(Ordering::Acquire)
    }

    /// Puts in a message and wakes that thread. If that thread has already ended, returns the message.
    pub(crate) fn post(&self, thread: usize, mail: Mail<M>) -> Result<(), Mail<M>> {
        self.shared.remotes[thread]
            .sender
            .send(mail)
            .map_err(|error| error.0)?;
        self.wake(thread);
        Ok(())
    }

    /// Draws the next sequence number of connections the runtime accepted. Starts at 0.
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

    fn wake(&self, thread: usize) {
        // The waker writes to an eventfd, triggers a kqueue user event, or posts one completion to a Windows
        // completion port, so a failure means that fd or handle is broken. Ignoring it could leave the thread
        // never waking, so it is surfaced here.
        self.shared.remotes[thread]
            .waker
            .wake()
            .expect("failed to wake an event-loop thread");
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
}
