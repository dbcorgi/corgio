//! The runtime's I/O: on top of epoll, kqueue, and IOCP (`mio`), the runtime reads and writes sockets on the
//! handler's behalf and passes the results on as completions.
//!
//! - `adaptive`: optional per-socket history for continuous reads
//! - `listen`: the listening sockets, accepting, and handing an accepted connection over to its thread
//! - `pool`: the buffer pool (the memory of `Sizes::count` buffers and the stack of free buffers)
//! - `socks`: the socket table, the requests pending on each socket, and the queue of completions to deliver to
//!   the handler
//! - `run`: the loop of one thread (distributing accepts, timers, messages, stopping)
//! - `wait`: a thread's seat (Poll, waker, message queue) and waiting in Poll

// The expression can borrow the entire context, including the counters. Keep no borrow across it.
macro_rules! profile {
    ($socks:expr, $category:ident, $work:expr) => {{
        #[cfg(feature = "loop-profile")]
        let start = $socks.profile.start();
        let result = $work;
        #[cfg(feature = "loop-profile")]
        $socks.profile.finish(start, |p| &mut p.$category);
        result
    }};
}

mod adaptive;
pub(crate) mod listen;
pub(crate) mod pool;
pub(crate) mod run;
pub(crate) mod socks;
pub(crate) mod wait;
