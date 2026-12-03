//! 런타임이 가진 소켓의 번호 [`Sock`]과 사용자 토큰, 완료에 싣는 오류.

use crate::slab::Key;
use std::io;

/// 사용자 토큰의 가장 큰 값(48비트). 이보다 큰 토큰을 주면 요청 메서드가 패닉한다. 위 16비트는 io_uring
/// 길에서 런타임이 쓴다.
pub const MAX_TOKEN: u64 = (1 << 48) - 1;

/// 런타임이 가진 TCP 소켓 하나를 가리키는 번호.
///
/// [`Handler::accepted`](crate::Handler::accepted), [`Context::connect`](crate::Context::connect),
/// [`Context::attach`](crate::Context::attach)가 준다. 번호는 그것을 만든 스레드에서만 뜻이 있다.
/// [`Context::close`](crate::Context::close)나 [`Context::detach`](crate::Context::detach)로 소켓이 자리를
/// 떠나면 번호는 죽고, 죽은 번호로 한 요청은 [`NotFound`](io::ErrorKind::NotFound)로 끝난다.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Sock(u64);

impl Sock {
    /// 처음부터 죽은 번호. 자리 번호 부분이 `u32::MAX`라 어떤 자리와도 맞지 않는다(`slab::Slab::insert`).
    pub(crate) const DEAD: Sock = Sock(u64::MAX);

    pub(crate) fn from_key(key: Key) -> Sock {
        Sock(key.as_usize() as u64)
    }

    pub(crate) fn key(self) -> Key {
        Key::from_usize(self.0 as usize)
    }

    pub(crate) fn token(self) -> mio::Token {
        mio::Token(self.0 as usize)
    }

    pub(crate) fn from_token(token: mio::Token) -> Sock {
        Sock(token.0 as u64)
    }
}

/// 토큰이 [`MAX_TOKEN`] 안인지 본다.
pub(crate) fn check_token(token: u64) {
    assert!(token <= MAX_TOKEN, "token {token} does not fit in 48 bits");
}

/// 취소된 요청의 오류.
pub(crate) fn canceled() -> io::Error {
    errno::error(errno::CANCELED, "operation canceled")
}

/// 버퍼가 모자라 끝난 받기의 오류.
pub(crate) fn no_buffers() -> io::Error {
    errno::error(errno::NO_BUFFERS, "no free buffer")
}

/// 죽은 [`Sock`]으로 한 요청의 오류.
pub(crate) fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "socket is closed or detached")
}

/// 완료에 싣는 OS 오류 번호. 번호는 OS마다 달라서 대상 OS별로 적었고, 플랫폼의 값과 같은지는 테스트가 본다.
mod errno {
    use std::io;

    #[cfg(target_os = "linux")]
    pub(super) const CANCELED: Option<i32> = Some(125);
    #[cfg(target_os = "linux")]
    pub(super) const NO_BUFFERS: Option<i32> = Some(105);

    #[cfg(target_os = "macos")]
    pub(super) const CANCELED: Option<i32> = Some(89);
    #[cfg(target_os = "macos")]
    pub(super) const NO_BUFFERS: Option<i32> = Some(55);

    /// ERROR_OPERATION_ABORTED: IOCP가 취소된 입출력에 돌려주는 값.
    #[cfg(windows)]
    pub(super) const CANCELED: Option<i32> = Some(995);
    /// WSAENOBUFS.
    #[cfg(windows)]
    pub(super) const NO_BUFFERS: Option<i32> = Some(10055);

    /// 그 밖의 유닉스는 번호를 확인하지 않았다. 번호 없는 오류를 싣는다.
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    pub(super) const CANCELED: Option<i32> = None;
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    pub(super) const NO_BUFFERS: Option<i32> = None;

    pub(super) fn error(code: Option<i32>, message: &'static str) -> io::Error {
        match code {
            Some(code) => io::Error::from_raw_os_error(code),
            None => io::Error::other(message),
        }
    }

    #[cfg(test)]
    mod tests {
        #[test]
        #[cfg(unix)]
        fn numbers_match_the_platform() {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                assert_eq!(super::CANCELED, Some(libc::ECANCELED));
                assert_eq!(super::NO_BUFFERS, Some(libc::ENOBUFS));
            }
        }

        #[test]
        #[cfg(windows)]
        fn numbers_match_the_platform() {
            use windows_sys::Win32::Foundation::ERROR_OPERATION_ABORTED;
            use windows_sys::Win32::Networking::WinSock::WSAENOBUFS;

            assert_eq!(super::CANCELED, Some(ERROR_OPERATION_ABORTED as i32));
            assert_eq!(super::NO_BUFFERS, Some(WSAENOBUFS));
        }
    }
}
