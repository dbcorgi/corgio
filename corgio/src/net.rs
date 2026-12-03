//! 런타임에 등록하는 논블로킹 소켓: [`TcpStream`], [`UdpSocket`].
//!
//! 리슨 소켓이 수락한 연결([`Handler::accepted`](crate::Handler::accepted))은 [`TcpStream`]으로 온다. 직접
//! 만드는 소켓은 [`TcpStream::connect`], [`UdpSocket::bind`]로 만들거나, 표준 라이브러리의 소켓을
//! `from_std`로 감싼다. 어느 것이든 논블로킹이고, [`Context::register`](crate::Context::register)로
//! 등록해 준비 이벤트를 받는다.
//!
//! 읽기와 쓰기는 이 타입의 메서드나 [`Read`]·[`Write`]로 한다. Windows에서는 등록한 소켓의 읽기와 쓰기가
//! 이 타입을 거쳐야 준비 이벤트가 다시 온다(`mio`가 IOCP 위에서 에지 트리거를 흉내 내는 방식이다.
//! [`Handler::ready`](crate::Handler::ready)). 그래서 등록한 소켓을 `AsFd`/`AsSocket`으로 빌려
//! 다른 길로 읽고 쓰면 안 된다. 소켓 옵션을 바꾸는 데는 써도 된다(`socket2::SockRef` 등).

#![forbid(unsafe_code)]

use std::fmt;
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::net::{Shutdown, SocketAddr};
#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, AsSocket, BorrowedSocket, RawSocket};

/// 논블로킹 TCP 연결.
pub struct TcpStream {
    inner: mio::net::TcpStream,
}

impl TcpStream {
    /// `addr`에 논블로킹으로 연결을 시작한다. 돌아온 소켓은 아직 맺어지지 않았을 수 있다.
    ///
    /// 맺어졌는지는 소켓을 쓰기로 등록해 쓰기 이벤트를 받은 뒤 [`take_error`](TcpStream::take_error)와
    /// [`peer_addr`](TcpStream::peer_addr)로 확인한다. `take_error`가 오류를 돌려주면 실패한 것이고,
    /// `peer_addr`가 [`NotConnected`](io::ErrorKind::NotConnected)를 돌려주면 아직 맺어지지 않은
    /// 것이다(이유 없이 온 이벤트). Windows에서는 맺어지는 중인 소켓의 `peer_addr`가 오류 없이 주소를
    /// 돌려주므로, 쓰기 이벤트를 받기 전에 물으면 맺어진 것으로 잘못 본다.
    ///
    /// # Errors
    ///
    /// 소켓을 만들지 못했거나 연결을 시작하지 못했으면 그 오류를 돌려준다.
    pub fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
        mio::net::TcpStream::connect(addr).map(TcpStream::from_mio)
    }

    /// 표준 라이브러리의 연결을 감싼다. 소켓의 모드는 바꾸지 않으므로, 논블로킹으로 바꿔 두는 것은
    /// 부르는 쪽의 몫이다(`set_nonblocking(true)`).
    pub fn from_std(stream: std::net::TcpStream) -> TcpStream {
        TcpStream::from_mio(mio::net::TcpStream::from_std(stream))
    }

    pub(crate) fn from_mio(inner: mio::net::TcpStream) -> TcpStream {
        TcpStream { inner }
    }

    pub(crate) fn into_mio(self) -> mio::net::TcpStream {
        self.inner
    }

    /// 상대의 주소.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.inner.peer_addr()
    }

    /// 이쪽의 주소.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// 연결의 읽는 쪽, 쓰는 쪽, 또는 양쪽을 닫는다.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.inner.shutdown(how)
    }

    /// `TCP_NODELAY`를 켜거나 끈다.
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.inner.set_nodelay(nodelay)
    }

    /// 소켓에 걸려 있는 오류(`SO_ERROR`)를 꺼내고 지운다.
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        self.inner.take_error()
    }

    /// 받은 바이트를 소켓에서 지우지 않고 `buf`에 읽는다.
    pub fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.peek(buf)
    }
}

impl Read for TcpStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buf)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.inner.read_vectored(bufs)
    }
}

impl Read for &TcpStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&self.inner).read(buf)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&self.inner).read_vectored(bufs)
    }
}

impl Write for TcpStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.inner.write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl Write for &TcpStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&self.inner).write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        (&self.inner).write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&self.inner).flush()
    }
}

impl From<TcpStream> for std::net::TcpStream {
    /// 표준 라이브러리의 연결로 바꾼다. 모드는 논블로킹 그대로다. 등록해 둔 소켓이면 먼저 등록을 해제한다.
    fn from(stream: TcpStream) -> std::net::TcpStream {
        stream.inner.into()
    }
}

impl fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

/// 논블로킹 UDP 소켓.
pub struct UdpSocket {
    inner: mio::net::UdpSocket,
}

impl UdpSocket {
    /// `addr`에 묶은 소켓을 만든다.
    ///
    /// # Errors
    ///
    /// 소켓을 만들지 못했거나 묶지 못했으면 그 오류를 돌려준다.
    pub fn bind(addr: SocketAddr) -> io::Result<UdpSocket> {
        mio::net::UdpSocket::bind(addr).map(|inner| UdpSocket { inner })
    }

    /// 표준 라이브러리의 소켓을 감싼다. 소켓의 모드는 바꾸지 않으므로, 논블로킹으로 바꿔 두는 것은
    /// 부르는 쪽의 몫이다(`set_nonblocking(true)`).
    pub fn from_std(socket: std::net::UdpSocket) -> UdpSocket {
        UdpSocket {
            inner: mio::net::UdpSocket::from_std(socket),
        }
    }

    /// 이쪽의 주소.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// `buf`를 `target`에 보낸다.
    pub fn send_to(&self, buf: &[u8], target: SocketAddr) -> io::Result<usize> {
        self.inner.send_to(buf, target)
    }

    /// 데이터그램 하나를 `buf`에 받고, 받은 수와 보낸 쪽의 주소를 돌려준다.
    pub fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        self.inner.recv_from(buf)
    }

    /// 데이터그램 하나를 `buf`에 받고 받은 수를 돌려준다.
    pub fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.recv(buf)
    }
}

impl fmt::Debug for UdpSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

// OS 번호를 빌려주는 트레이트. 유닉스에서는 이것으로 등록되고(`crate::Source`), 두 OS 모두에서
// `socket2::SockRef`처럼 소켓 옵션을 다루는 크레이트가 쓴다.
macro_rules! os_handle {
    ($socket:ty) => {
        #[cfg(unix)]
        impl AsRawFd for $socket {
            fn as_raw_fd(&self) -> RawFd {
                self.inner.as_raw_fd()
            }
        }

        #[cfg(unix)]
        impl AsFd for $socket {
            fn as_fd(&self) -> BorrowedFd<'_> {
                self.inner.as_fd()
            }
        }

        #[cfg(windows)]
        impl AsRawSocket for $socket {
            fn as_raw_socket(&self) -> RawSocket {
                self.inner.as_raw_socket()
            }
        }

        #[cfg(windows)]
        impl AsSocket for $socket {
            fn as_socket(&self) -> BorrowedSocket<'_> {
                self.inner.as_socket()
            }
        }

        // Windows에서는 소켓을 안쪽 `mio` 소켓으로 등록해야 한다. `mio`가 그 소켓의 I/O를 보며 이벤트를
        // 다시 켜기 때문이다. 유닉스에서는 `AsRawFd`로 등록된다(`crate::raw`).
        #[cfg(windows)]
        impl crate::raw::sealed::Sealed for $socket {
            fn raw_source(&self, _: crate::raw::sealed::Token) -> crate::raw::RawSource {
                self.inner.as_raw_socket()
            }

            fn register(
                &mut self,
                registry: &mio::Registry,
                token: mio::Token,
                interest: mio::Interest,
                _: crate::raw::sealed::Token,
            ) -> io::Result<()> {
                registry.register(&mut self.inner, token, interest)
            }

            fn reregister(
                &mut self,
                registry: &mio::Registry,
                token: mio::Token,
                interest: mio::Interest,
                _: crate::raw::sealed::Token,
            ) -> io::Result<()> {
                registry.reregister(&mut self.inner, token, interest)
            }

            fn deregister(
                &mut self,
                registry: &mio::Registry,
                _: crate::raw::sealed::Token,
            ) -> io::Result<()> {
                registry.deregister(&mut self.inner)
            }
        }
    };
}

os_handle!(TcpStream);
os_handle!(UdpSocket);
