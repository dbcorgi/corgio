//! 런타임에 등록할 수 있는 소스: [`Source`].
//!
//! 런타임은 등록할 때 소스의 정체, 곧 OS가 그 소스에 준 번호(유닉스에서는 파일 디스크립터, Windows에서는
//! 소켓 핸들)를 적어 두고, 같은 소스가 두 번 등록되는지와 번호([`Id`](crate::Id))에 맞는 소스가 왔는지를
//! 이것으로 본다. Poll에 등록하는 일은 OS마다 다르다. 유닉스에서는 파일 디스크립터를 그대로 등록하고
//! (`mio::unix::SourceFd`), Windows에서는 `corgio::net`의 소켓이 안쪽 `mio` 소켓을 등록한다(`crate::net`).

#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::RawSocket;

/// OS가 소스에 준 번호.
#[cfg(unix)]
pub(crate) type RawSource = RawFd;
/// OS가 소스에 준 번호.
#[cfg(windows)]
pub(crate) type RawSource = RawSocket;

/// 런타임에 등록할 수 있는 소스. [`Context::register`](crate::Context::register)가 받는다.
///
/// 이 트레이트는 직접 구현하지 않는다. 등록할 수 있는 것이 OS마다 다르다.
///
/// - 유닉스(Linux, macOS): `std::os::fd::AsRawFd`를 구현한 모든 타입. [`net`](crate::net)의 소켓,
///   표준 라이브러리의 소켓(`std::net::TcpListener`, `std::os::unix::net::UnixStream` 등), 다른
///   크레이트가 내주는 파일 디스크립터가 모두 든다. 논블로킹으로 바꿔 두는 것은 등록하는 쪽의 몫이다.
/// - Windows: [`net::TcpStream`](crate::net::TcpStream)과 [`net::UdpSocket`](crate::net::UdpSocket)뿐이다.
///   Windows에서는 등록한 소켓의 읽기와 쓰기가 `mio`를 거쳐야 준비 이벤트가 다시 오므로, 런타임이 I/O를 볼
///   수 있는 이 두 타입만 받는다. 표준 라이브러리의 소켓은 `from_std`로 감싸서 등록한다. 리슨 소켓을 직접
///   등록하는 길은 없다(리슨은 [`Builder::listen`](crate::Builder::listen)이 맡는다).
pub trait Source: sealed::Sealed {}

impl<T: sealed::Sealed + ?Sized> Source for T {}

pub(crate) mod sealed {
    use super::RawSource;
    use std::io;

    /// [`Source`](super::Source)를 크레이트 밖에서 구현하지 못하게 막고, 번호를 꺼내고 Poll에 등록하는
    /// 메서드를 크레이트 안에서만 부를 수 있게 한다.
    ///
    /// 메서드마다 받는 [`Token`]은 크레이트 밖에서 이름을 댈 수 없어, 밖의 코드는 `S: Source`를 가지고도
    /// 이 메서드를 부르지 못한다. 메서드에 든 `mio`의 타입이 공개 API로 새지 않게 하려는 것이다.
    pub trait Sealed {
        /// OS가 이 소스에 준 번호.
        fn raw_source(&self, token: Token) -> RawSource;

        /// `registry`에 등록한다.
        fn register(
            &mut self,
            registry: &mio::Registry,
            token: mio::Token,
            interest: mio::Interest,
            _: Token,
        ) -> io::Result<()>;

        /// 등록을 고친다.
        fn reregister(
            &mut self,
            registry: &mio::Registry,
            token: mio::Token,
            interest: mio::Interest,
            _: Token,
        ) -> io::Result<()>;

        /// 등록을 해제한다.
        fn deregister(&mut self, registry: &mio::Registry, _: Token) -> io::Result<()>;
    }

    /// [`Sealed`]의 메서드를 부를 자격. 크레이트 안에서만 만들 수 있다.
    pub struct Token;
}

// 파일 디스크립터를 그대로 등록한다. epoll과 kqueue의 `mio` 소스는 사용자 공간에 상태를 두지 않으므로
// `mio` 소켓으로 등록한 것과 같다(`mio` 1.2.5 `src/sys/unix/selector/stateless_io_source.rs`). 다른 점은
// `mio` 소켓이 디버그 빌드에서 하던 검사 하나다. 한 소켓을 다른 Poll에 다시 등록하면 오류를 내던 것인데,
// 여기서는 그 검사가 없다([`Context::register`](crate::Context::register)의 문서).
#[cfg(unix)]
impl<T: AsRawFd + ?Sized> sealed::Sealed for T {
    fn raw_source(&self, _: sealed::Token) -> RawSource {
        self.as_raw_fd()
    }

    fn register(
        &mut self,
        registry: &mio::Registry,
        token: mio::Token,
        interest: mio::Interest,
        _: sealed::Token,
    ) -> io::Result<()> {
        registry.register(&mut mio::unix::SourceFd(&self.as_raw_fd()), token, interest)
    }

    fn reregister(
        &mut self,
        registry: &mio::Registry,
        token: mio::Token,
        interest: mio::Interest,
        _: sealed::Token,
    ) -> io::Result<()> {
        registry.reregister(&mut mio::unix::SourceFd(&self.as_raw_fd()), token, interest)
    }

    fn deregister(&mut self, registry: &mio::Registry, _: sealed::Token) -> io::Result<()> {
        registry.deregister(&mut mio::unix::SourceFd(&self.as_raw_fd()))
    }
}
