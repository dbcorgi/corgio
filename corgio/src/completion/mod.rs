//! 완료(completion) 방식 런타임. 이 모듈은 준비 방식을 지우기 전까지만 있는 임시 이름이다.
//!
//! 준비 방식([`crate::Handler`])에서는 런타임이 "읽어 볼 차례"를 알리고 핸들러가 소켓을 직접 읽고 쓴다. 완료
//! 방식에서는 핸들러가 [`Context`]에 요청(받기, 보내기, 닫기 등)을 넣고, 런타임이 그 요청을 대신 해서 결과를
//! [`Handler::completed`]에 넘긴다.
//!
//! - 소켓은 런타임이 갖는다. 핸들러는 번호 [`Sock`](자리 번호와 세대)만 쥔다. 닫은 소켓의 번호는 죽고, 같은
//!   자리가 다시 쓰여도 세대가 달라 옛 번호로는 새 소켓을 건드리지 못한다.
//! - 받은 바이트와 보낼 바이트는 런타임의 버퍼 [`Buf`]로 오간다. 버퍼는 스레드마다 2048개(하나에 64 KiB)다.
//! - 요청마다 꼭 하나의 마지막 완료가 온다. 완료는 요청 메서드가 돌아간 뒤에 전해진다(재진입이 없다).
//! - 요청에는 사용자 토큰(`0..=`[`MAX_TOKEN`])을 싣는다. 런타임은 뜻을 모르고 완료와 함께 그대로 돌려준다.
//!
//! [`Builder::start_completion`](crate::Builder::start_completion)으로 띄운다. 어느 길로 도는지(`poll` 길:
//! epoll·kqueue·IOCP 위에서 런타임이 읽고 쓰는 길)는 [`Builder::io`](crate::Builder::io)와
//! [`Runtime::io`](crate::Runtime::io)에 있다. 지금은 poll 길만 있다.
//!
//! 취소된 요청의 오류는 OS의 `ECANCELED`(Windows에서는 `ERROR_OPERATION_ABORTED`)이고, 버퍼가 모자라 끝난
//! 받기의 오류는 `ENOBUFS`(Windows에서는 `WSAENOBUFS`)다. [`std::io::Error::raw_os_error`]로 견준다. 닫았거나
//! 떼어 낸 [`Sock`]으로 한 요청은 패닉하지 않고 [`NotFound`](std::io::ErrorKind::NotFound)로 끝난다.
//!
//! **그룹과 몫.** 스레드가 맡은 소켓을 그룹([`crate::Group`])으로 묶고, 받는 바이트를 그룹의 몫(1부터
//! [`crate::MAX_SHARE`]까지, 기본 그룹은 처음에 [`crate::DEFAULT_SHARE`])대로 나눌 수 있다. 준비 방식과 달리
//! 나누는 것은 핸들러 호출 시간이 아니라 받은 바이트이고, 받기가 걸린 소켓이 있는 그룹이 둘 이상일 때만
//! 나눈다. 그런 그룹이 하나 이하인 스레드는 그룹이 없는 것과 같은 길로 돈다. 자세한 약속은 [`Context`]의
//! 「그룹과 몫」에 있다.

mod buf;
mod context;
mod flows;
pub(crate) mod poll;

pub use buf::{Buf, Buffers};
pub use context::{Completion, Context, Handler};

use crate::slab::Key;
use std::io;

/// 사용자 토큰의 가장 큰 값(48비트). 이보다 큰 토큰을 주면 요청 메서드가 패닉한다. 위 16비트는 io_uring
/// 길에서 런타임이 쓴다.
pub const MAX_TOKEN: u64 = (1 << 48) - 1;

/// 런타임이 가진 TCP 소켓 하나를 가리키는 번호.
///
/// [`Handler::accepted`], [`Context::connect`], [`Context::attach`]가 준다. 번호는 그것을 만든 스레드에서만
/// 뜻이 있다. [`Context::close`]나 [`Context::detach`]로 소켓이 자리를 떠나면 번호는 죽고, 죽은 번호로 한
/// 요청은 [`NotFound`](io::ErrorKind::NotFound)로 끝난다.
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
fn check_token(token: u64) {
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
