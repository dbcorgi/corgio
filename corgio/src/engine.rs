//! The contract between [`Context`](crate::Context) and the code that drives the sockets: the requests a handler
//! makes, and the buffer store those requests use. `Context` and `Buffers` call only what is declared here, with
//! one exception: `Context::adopt`, which only the loop calls, puts an accepted connection in the socket table.

use crate::buf::{Buf, BufferStats, Sizes};
use crate::sock::{Sock, SocketRef};
use std::cell::{Ref, RefMut};
use std::io;
use std::net::SocketAddr;

/// The requests a handler makes on its thread's sockets. `connect`, `recv`, `cancel_recv`, `send`,
/// `send_vectored`, `shutdown_write` and `close` end with a completion delivered later; the other methods answer
/// on return.
pub(crate) trait Engine {
    /// Starts a connection. Also returns `true` if the socket was put in the table. If it fails on the spot, the
    /// result is a dead number and `Done(Err)`.
    fn connect(&mut self, addr: SocketAddr, token: u64) -> (Sock, bool);

    /// Puts a standard library connection in the table and returns its number, first switching it to
    /// non-blocking if `switch`. Returns the error if it cannot switch the connection or cannot put it in.
    fn attach(&mut self, stream: std::net::TcpStream, switch: bool) -> io::Result<Sock>;

    /// Detaches the socket. The second value tells whether its slot was removed from the table.
    fn detach(&mut self, sock: Sock) -> (io::Result<std::net::TcpStream>, bool);

    /// Arms a receive on the socket. Each received buffer arrives as `Recv`; with `once`, the receive ends after
    /// one buffer. Without buffers to read into, it waits for them. For a dead number it is
    /// `Recv(Err(NotFound), false)`. Panics if a receive is already pending.
    fn recv(&mut self, sock: Sock, token: u64, once: bool);

    /// Cancels the receive pending (armed or waiting for buffers) on the socket: it ends with
    /// `Recv(Err(ECANCELED), false)`, and this request with `Done(Ok(()))`. If no receive is pending, or for a dead
    /// number, this request ends with `Done(Err(NotFound))`.
    fn cancel_recv(&mut self, sock: Sock, token: u64);

    /// Disarms the one-shot receive pending (armed or waiting for buffers) on the socket, without a completion.
    /// `NotFound` for a dead number or when no receive is pending, `InvalidInput` when the pending receive is a
    /// continuing one; then nothing is changed.
    fn disarm_recv(&mut self, sock: Sock) -> io::Result<()>;

    /// Sends the used range of `buf`. The result arrives as `Sent`, and until then the buffer is sending. For a
    /// dead number it is `Sent(Err(NotFound))` and the buffer does not become sending. Panics if a send is already
    /// pending on the socket.
    fn send(&mut self, sock: Sock, buf: &Buf, token: u64);

    /// Sends the used ranges of `bufs`, in order, as one send: `send` with several buffers. The result arrives as
    /// one `Sent` with the bytes written counted across the buffers in order, and until then every buffer is
    /// sending. Empty buffers are skipped. For a dead number it is `Sent(Err(NotFound))` and no buffer becomes
    /// sending. Panics if `bufs` is empty or holds more than `MAX_SEND_BUFS` buffers, or if a send is already
    /// pending on the socket.
    fn send_vectored(&mut self, sock: Sock, bufs: &[Buf], token: u64);

    /// Sends `bytes`, which need no buffer: `send` of a static slice. The result arrives as `Sent`. For a dead
    /// number it is `Sent(Err(NotFound))`. Panics if a send is already pending on the socket, or if `bytes` is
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
