//! Listening on the io_uring path: each thread opens an SO_REUSEPORT listening socket and arms a multishot accept.
//! The kernel splits incoming connections between those sockets, so `Balance` is not used and connections are
//! never handed to another thread.

use super::socks::Socks;
use crate::handler::{Backend, Context, Handler};
use crate::listen::{is_per_connection, ACCEPT_RETRY_DELAY};
use crate::timers::{self, Owner};
use socket2::{Domain, Socket, Type};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};

/// Opens as many listening sockets per address as there are threads. The first returned value is the list of
/// listening sockets per thread (in `Builder::listen` order), and the second is the address actually bound for
/// each address. With port 0, the other threads also use the port the kernel chose for the first socket. If a
/// socket cannot be opened, the error is `listen <address>: <reason>`.
pub(crate) fn open(
    addrs: &[SocketAddr],
    threads: usize,
) -> io::Result<(Vec<Vec<TcpListener>>, Vec<SocketAddr>)> {
    let mut listeners: Vec<Vec<TcpListener>> = (0..threads).map(|_| Vec::new()).collect();
    let mut local_addrs = Vec::with_capacity(addrs.len());
    for &addr in addrs {
        let listen_error = |e: io::Error| io::Error::new(e.kind(), format!("listen {addr}: {e}"));
        let first = listener(addr).map_err(listen_error)?;
        let local = first.local_addr().map_err(listen_error)?;
        listeners[0].push(first);
        for sockets in &mut listeners[1..] {
            sockets.push(listener(local).map_err(listen_error)?);
        }
        local_addrs.push(local);
    }
    Ok((listeners, local_addrs))
}

/// One SO_REUSEPORT listening socket (non-blocking, `CLOEXEC`). When as many are opened on the same address as
/// there are threads, the kernel splits incoming connections between those sockets.
fn listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(
        Domain::for_address(addr),
        Type::STREAM.nonblocking().cloexec(),
        None,
    )?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    Ok(socket.into())
}

fn socks<'c, M>(cx: &'c mut Context<'_, M>) -> &'c mut Socks {
    match &mut cx.backend {
        Backend::Uring(socks) => socks,
        Backend::Poll(_) => unreachable!("the io_uring socket table on the poll path"),
    }
}

/// Re-arms the multishot accept of listening socket `at`.
pub(crate) fn rearm<M>(cx: &mut Context<'_, M>, listeners: &[TcpListener], at: usize) {
    #[cfg(test)]
    super::run::ACCEPT_REARMS.with(|count| count.set(count.get() + 1));
    socks(cx).accept(at, listeners[at].as_raw_fd());
}

/// One accept completion. For a new connection, turns on `TCP_NODELAY`, puts it in the table, and gives it to the
/// handler. An error that affects only one connection is skipped. Any other error is reported to the handler, and
/// if the multishot has ended, it is re-armed 0.5 seconds later (the same value as the poll path). If the
/// multishot ended without an error, it is re-armed right away. Returns `true` if the handler was called.
pub(crate) fn on_accept<H: Handler>(
    handler: &mut H,
    cx: &mut Context<'_, H::Message>,
    listeners: &[TcpListener],
    at: usize,
    result: i32,
    more: bool,
) -> bool {
    if result >= 0 {
        if !more {
            rearm(cx, listeners, at);
        }
        // SAFETY: the fd is one the kernel just opened for this process (the result of accept), and nothing else
        // uses or closes it.
        let stream = unsafe { TcpStream::from_raw_fd(result) };
        match stream.set_nodelay(true) {
            Ok(()) => {
                let sock = socks(cx).adopt(stream);
                handler.accepted(cx, at, sock);
            }
            Err(error) => handler.accept_error(cx, at, error),
        }
        return true;
    }
    let error = io::Error::from_raw_os_error(-result);
    if is_per_connection(&error) {
        if !more {
            rearm(cx, listeners, at);
        }
        return false;
    }
    if !more {
        let retry_at = timers::now() + ACCEPT_RETRY_DELAY;
        cx.timers.set(Some(retry_at), Owner::ListenRetry(at));
    }
    handler.accept_error(cx, at, error);
    true
}
