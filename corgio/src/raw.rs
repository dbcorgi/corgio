//! 소스의 정체: OS가 그 소스에 준 번호. 유닉스에서는 파일 디스크립터, Windows에서는 소켓 핸들이다.
//!
//! 런타임은 등록할 때 이 번호를 적어 두고, 같은 소스가 두 번 등록되는지와 번호([`Id`](crate::Id))에
//! 맞는 소스가 왔는지를 이것으로 본다. `mio`도 소스를 OS별로 같은 방식으로 가른다:
//! `IoSource<T>`는 유닉스에서 `T: AsRawFd`, Windows에서 `T: AsRawSocket`일 때 `event::Source`다.

#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, RawSocket};

/// OS가 소스에 준 번호.
#[cfg(unix)]
pub(crate) type RawSource = RawFd;
/// OS가 소스에 준 번호.
#[cfg(windows)]
pub(crate) type RawSource = RawSocket;

/// 런타임에 등록할 수 있는 소스가 갖춰야 하는 것: OS가 그 소스에 준 번호를 내줄 수 있다.
///
/// 이 트레이트는 직접 구현하지 않는다. 표준 라이브러리의 트레이트를 구현한 타입이면 저절로 갖춘다.
///
/// - 유닉스(Linux, macOS): `std::os::fd::AsRawFd`를 구현한 모든 타입.
/// - Windows: `std::os::windows::io::AsRawSocket`을 구현한 모든 타입.
///
/// `mio`의 소켓([`mio::net::TcpStream`], [`mio::net::TcpListener`], [`mio::net::UdpSocket`])은 세
/// OS 모두에서 여기에 든다. Windows에서 소켓이 아닌 소스(`mio::windows::NamedPipe`처럼 소켓 핸들이
/// 없는 것)는 여기에 들지 않아, [`Context::register`](crate::Context::register)로 등록할 수 없다.
///
/// 런타임은 등록된 소스의 이 번호를 적어 두고, 같은 소스가 두 번 등록되는지와 번호
/// ([`Id`](crate::Id))에 맞는 소스가 왔는지를 그것으로 본다.
pub trait AsRawSource: sealed::Sealed {}

impl<T: sealed::Sealed + ?Sized> AsRawSource for T {}

pub(crate) mod sealed {
    use super::RawSource;

    /// [`AsRawSource`](super::AsRawSource)를 크레이트 밖에서 구현하지 못하게 막고, 번호를 꺼내는
    /// 메서드를 크레이트 안에서만 부를 수 있게 한다.
    pub trait Sealed {
        /// OS가 이 소스에 준 번호. [`Token`]은 크레이트 밖에서 이름을 댈 수 없어, 밖의 코드는
        /// `S: AsRawSource`를 가지고도 이 메서드를 부르지 못한다. 번호의 타입이 OS마다 달라서다.
        fn raw_source(&self, token: Token) -> RawSource;
    }

    /// [`Sealed::raw_source`]를 부를 자격. 크레이트 안에서만 만들 수 있다.
    pub struct Token;
}

#[cfg(unix)]
impl<T: AsRawFd + ?Sized> sealed::Sealed for T {
    fn raw_source(&self, _: sealed::Token) -> RawSource {
        self.as_raw_fd()
    }
}

#[cfg(windows)]
impl<T: AsRawSocket + ?Sized> sealed::Sealed for T {
    fn raw_source(&self, _: sealed::Token) -> RawSource {
        self.as_raw_socket()
    }
}
