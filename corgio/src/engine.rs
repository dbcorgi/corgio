//! The contract between [`Context`](crate::Context) and the code that drives the sockets: the requests a handler
//! makes, and the buffer store those requests use. `Context` and `Buffers` call only what is declared here, with
//! one exception: `Context::adopt`, which only the loop calls, puts an accepted connection in the socket table.

use crate::buf::{Buf, BufferStats, Sizes};
use crate::sock::{AttachError, Sock, SocketRef};
use std::cell::{Ref, RefMut};
use std::io;
use std::net::SocketAddr;
use std::time::Instant;

/// How long a receive stays armed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Arm {
    /// Until finished, cancelled, or ended by EOF or an error. Every buffer comes with `more = true`.
    Continuing,
    /// For one buffer, which comes with `more = false`.
    Buffer,
    /// For one read, which fills as many buffers as a read of a continuing receive would. Every buffer of the
    /// read comes with `more = true`, except the last. Only the TLS stream arms it.
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    Read,
}

/// Only `Detached` and `Closed` remove a live slot. Keep preflight refusals distinct from OS errors,
/// which can have the same error kinds even when restoring the registration failed.
pub(crate) enum Detach {
    Detached(std::net::TcpStream),
    Dead,
    Busy,
    Retained(io::Error),
    Closed(io::Error),
}

/// The requests a handler makes on its thread's sockets. `connect`, `recv`, `cancel_recv`, `send`,
/// `send_vectored`, `shutdown_write` and `close` produce completions later unless a receive is disarmed or
/// finished synchronously. The other methods answer on return.
pub(crate) trait Engine {
    /// Starts a connection. Also returns `true` if the socket was put in the table. If it fails on the spot, the
    /// result is a dead number and `Done(Err)`.
    fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool);

    /// Puts a standard library connection in the table and returns its number, first switching it to
    /// non-blocking if `switch`. Returns the error if it cannot switch the connection or cannot put it in.
    fn attach(&mut self, stream: std::net::TcpStream, switch: bool) -> Result<Sock, AttachError>;

    /// An expected TLS read must still be armed: otherwise its completion is already queued.
    fn detach(&mut self, sock: Sock, read: Option<u64>) -> Detach;

    /// Arms a receive on the socket. Each received buffer arrives as `Recv`; `arm` tells when the receive ends.
    /// Without buffers to read into, it waits for them. For a dead number it is `Recv(Err(NotFound), false)`.
    /// Panics if a receive is already pending.
    fn recv(&mut self, sock: Sock, token: u64, arm: Arm);

    /// Cancels the receive pending (armed or waiting for buffers) on the socket: it ends with
    /// `Recv(Err(ECANCELED), false)`, and this request with `Done(Ok(()))`. If no receive is pending, or for a dead
    /// number, this request ends with `Done(Err(NotFound))`.
    fn cancel_recv(&mut self, sock: Sock, token: u64);

    /// Disarms the receive for one buffer or one read pending (armed or waiting for buffers) on the socket,
    /// without a completion. `NotFound` for a dead number or when no receive is pending, `InvalidInput` when the
    /// pending receive is a continuing one; then nothing is changed.
    fn disarm_recv(&mut self, sock: Sock) -> io::Result<()>;

    /// Ends the matching continuing receive without a final completion only when no delivery is pending
    /// and the socket is idle. A refusal changes nothing.
    fn finish_recv(&mut self, sock: Sock, token: u64) -> bool;

    /// Sends the used range of `buf`. The result arrives as `Sent`, and until then the buffer is sending. For a
    /// dead number it is `Sent(Err(NotFound), None)` and the buffer does not become sending. Panics if a send is already
    /// pending on the socket.
    fn send(&mut self, sock: Sock, buf: &Buf, token: u64);

    /// Sends the used ranges of `bufs`, in order, as one send: `send` with several buffers. The result arrives as
    /// one `Sent` with the bytes written counted across the buffers in order, and until then every buffer is
    /// sending. The optional vector follows them from its offset and comes back with the result, even on error.
    /// The vector counts as one of the `1..=MAX_SEND_BUFS` buffers.
    fn send_vectored(
        &mut self,
        sock: Sock,
        bufs: &[Buf],
        owned: Option<(Vec<u8>, usize)>,
        token: u64,
    );

    /// Sends `bytes`, which need no buffer: `send` of a static slice. The result arrives as `Sent`. For a dead
    /// number it is `Sent(Err(NotFound), None)`. Panics if a send is already pending on the socket, or if `bytes` is
    /// longer than `u32::MAX`.
    fn send_static(&mut self, sock: Sock, bytes: &'static [u8], token: u64);

    /// Shuts down the sending side of the socket. The result arrives as `Done`; for a dead number it is
    /// `Done(Err(NotFound))`. Panics if a send is pending on the socket.
    fn shutdown_write(&mut self, sock: Sock, token: u64);

    /// Closes the socket. `true` if it closed the slot of a live socket.
    fn close(&mut self, sock: Sock, token: u64) -> bool;

    /// Makes the next round run without waiting.
    fn request_turn(&mut self);

    /// The peer's address. `NotFound` for a dead number.
    fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr>;

    /// The local address. `NotFound` for a dead number.
    fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr>;

    /// The OS socket, lent for socket options. `NotFound` for a dead number.
    fn socket(&self, sock: Sock) -> io::Result<SocketRef<'_>>;

    /// The buffer metrics of the whole thread.
    fn buffer_stats(&self) -> BufferStats;

    fn recv_waiting_since(&self, sock: Sock) -> io::Result<Option<Instant>>;

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    fn read_armed(&self, sock: Sock, token: u64) -> bool;
}

/// The store of a thread's buffers.
pub(crate) trait BufferStore {
    /// The buffer size and count, and the number of buffers read at once after a full read.
    fn sizes(&self) -> Sizes;

    /// Takes one remaining buffer. `None` if there is none.
    fn take(&self) -> Option<u16>;

    /// Returns a buffer to the store. If it was handed out by a receive, lowers the held count. Panics if the
    /// buffer is sending, is borrowed, or is not taken.
    fn give(&self, bid: u16);

    /// The number of free buffers.
    fn free(&self) -> usize;

    /// Borrows the buffer's used range.
    fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]>;

    /// Borrows the empty space at the back of the buffer (from the end of the used range to the end of the
    /// buffer).
    fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]>;
}
