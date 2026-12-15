//! Batching for handlers that own a socket's output buffers.

use crate::{Buf, Context, Sock, MAX_SEND_BUFS};
use std::collections::VecDeque;
use std::io;

/// An ordered queue of buffers for one socket, owned by its handler.
///
/// Call [`push`](Self::push) and [`send_next`](Self::send_next) as data arrives. On
/// [`Sent`](crate::Completion::Sent), call [`on_sent`](Self::on_sent) and, on success, `send_next` again.
/// The first buffer can go out immediately. Buffers that arrive during a send can go out together.
/// Use one queue per destination and do not issue other sends on the socket while a send is pending.
///
/// The handler decides when to stop accepting input. A batch limit does not limit the backlog.
/// On EOF, drain the queue before shutting down the write side. On close, discard waiting buffers and
/// still handle the last `Sent` before dropping the queue. As with [`Buf`], dropping a nonempty queue
/// without returning its buffers loses them from the pool.
#[derive(Default)]
pub struct SendQueue {
    // A pending request owns the first `pending` entries. New arrivals only append to the tail.
    bufs: VecDeque<Buf>,
    pending: usize,
}

impl SendQueue {
    /// Creates an empty queue without allocating.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a buffer. Empty buffers are returned to the pool when they reach the front.
    pub fn push(&mut self, buf: Buf) {
        self.bufs.push_back(buf);
    }

    /// Whether the queue holds neither waiting nor in-flight buffers.
    pub fn is_empty(&self) -> bool {
        self.bufs.is_empty()
    }

    /// Whether any buffers are waiting behind the current send or for the first send.
    pub fn has_waiting(&self) -> bool {
        self.bufs.len() > self.pending
    }

    /// The byte count of the pending request, or zero if idle.
    pub fn in_flight_bytes(&self) -> usize {
        self.bufs.range(..self.pending).map(Buf::len).sum()
    }

    /// The bytes waiting to be submitted. Visits each waiting buffer.
    pub fn waiting_bytes(&self) -> usize {
        self.bufs.range(self.pending..).map(Buf::len).sum()
    }

    /// If idle, submits up to `limit` buffers in one request. Returns true exactly when a new
    /// [`Sent`](crate::Completion::Sent) will arrive with this token. Never waits to fill a batch.
    ///
    /// # Panics
    ///
    /// Panics if `limit` is outside `1..=MAX_SEND_BUFS`, or if [`Context::send_vectored`] would panic.
    pub fn send_next<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        sock: Sock,
        token: u64,
        limit: usize,
    ) -> bool {
        assert!((1..=MAX_SEND_BUFS).contains(&limit));
        if self.pending != 0 {
            return false;
        }
        while self.bufs.front().is_some_and(Buf::is_empty) {
            cx.release(self.bufs.pop_front().unwrap());
        }
        let count = self.bufs.len().min(limit);
        if count == 0 {
            return false;
        }
        if count == 1 {
            cx.send(sock, &self.bufs[0], token);
        } else {
            // Only move buffer handles if the batch straddles the end of the deque.
            if self.bufs.as_slices().0.len() < count {
                self.bufs.make_contiguous();
            }
            cx.send_vectored(sock, &self.bufs.as_slices().0[..count], None, token);
        }
        self.pending = count;
        true
    }

    /// Accounts for the matching [`Sent`](crate::Completion::Sent). Returns fully sent buffers to
    /// the pool and leaves the unsent suffix at the front. Does not submit the next request.
    ///
    /// # Errors
    ///
    /// On a send error, releases the whole queue and returns the error. Close the socket, since
    /// part of the data may have been written.
    ///
    /// # Panics
    ///
    /// Panics if there is no pending request or the byte count exceeds the submitted bytes.
    pub fn on_sent<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        result: io::Result<usize>,
    ) -> io::Result<()> {
        let count = std::mem::take(&mut self.pending);
        assert!(count != 0, "no send pending");
        let mut written = match result {
            Ok(n) => n,
            Err(e) => {
                self.discard_waiting(cx);
                return Err(e);
            }
        };
        for _ in 0..count {
            let buf = self.bufs.front_mut().unwrap();
            if written < buf.len() {
                buf.advance(written);
                return Ok(());
            }
            written -= buf.len();
            cx.release(self.bufs.pop_front().unwrap());
        }
        assert_eq!(written, 0, "more bytes sent than submitted");
        Ok(())
    }

    /// Releases waiting buffers. The buffers of an outstanding request stay until `on_sent`.
    /// If closing, discard any remaining suffix after that completion too.
    pub fn discard_waiting<M>(&mut self, cx: &mut Context<'_, M>) {
        for buf in self.bufs.drain(self.pending..) {
            cx.release(buf);
        }
    }
}
