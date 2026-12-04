//! 리슨 소켓: 연결을 수락해 스레드에 나눠 준다.

use crate::handle::{Handle, Mail};
use mio::net::{TcpListener, TcpStream};
use mio::{Interest, Registry, Token};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Duration;

// 리슨 소켓이 한 차례에 수락하는 연결 수의 상한. 연결이 몰려와도 같은 스레드의 다른 일이 밀리지 않게 한다.
pub(crate) const ACCEPT_BATCH: usize = 64;

// 연결 하나에 그치지 않는 오류(파일 디스크립터 부족 등)로 수락에 실패한 뒤 다시 수락해 보기까지 쉬는 시간.
// 곧바로 다시 수락하면 같은 오류로 헛돌고, 다음 준비 이벤트만 기다리면 새 연결이 오지 않는 한 대기열의
// 연결이 영영 남는다(에지 트리거). nginx가 EMFILE/ENFILE에서 수락을 끄고 다시 켜기까지 쓰는
// accept_mutex_delay의 기본값(500ms, ngx_event_accept.c)과 같은 값이다.
pub(crate) const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(500);

/// `listener`번 리슨 소켓을 맡을 스레드. 리슨 소켓이 여럿이면 스레드에 돌아가며 놓인다.
pub(crate) fn home(listener: usize, threads: usize) -> usize {
    listener % threads
}

/// 런타임이 `sequence`번째(0부터)로 받은 연결을 맡을 스레드(`Balance::RoundRobin`).
fn assign(sequence: usize, threads: usize) -> usize {
    sequence % threads
}

/// 스레드 `threads`개 가운데 센 소켓 수(`count(스레드 번호)`)가 가장 작은 스레드(`Balance::FewestSources`).
/// 가장 작은 값이 여럿이면 `start`번 스레드부터 번호 순으로(끝에서 0으로 돌아) 훑어 처음 만난 스레드다.
/// 스레드마다 `count`를 한 번씩만 부른다.
fn fewest(threads: usize, start: usize, count: impl Fn(usize) -> usize) -> usize {
    let mut chosen = start;
    let mut least = usize::MAX;
    for offset in 0..threads {
        let thread = (start + offset) % threads;
        let value = count(thread);
        if value < least {
            chosen = thread;
            least = value;
        }
    }
    chosen
}

/// 수락하려던 연결 하나에 그치는 accept 오류의 errno.
///
/// Linux의 accept(2)는 수락하려던 연결에 걸려 있던 네트워크 오류를 accept의 오류로 돌려주며, 이런 오류는
/// EAGAIN처럼 보고 다시 수락하라고 한다: ENETDOWN, EPROTO, ENOPROTOOPT, EHOSTDOWN, ENONET, EHOSTUNREACH,
/// EOPNOTSUPP, ENETUNREACH. 여기에 수락하기 전에 상대가 끊은 연결(ECONNABORTED)과 방화벽이 막은 연결(EPERM)을
/// 더한다. ECONNRESET과 ECONNREFUSED는 accept(2)에 적혀 있지 않지만, 나온다면 연결 하나의 일이라
/// 리슨 소켓을 쉬게 하면 안 되므로 조심하는 뜻에서 함께 둔다(hyper도 그렇게 한다). 표준 라이브러리는
/// 이 가운데 여럿을 따로 구분하지 않으므로 errno로 가른다. 번호는 OS마다 달라서 대상 OS별로 적었고,
/// `libc`의 값과 같은지는 테스트가 확인한다.
#[cfg(target_os = "linux")]
mod errno {
    /// 허용되지 않은 동작. 방화벽 규칙이 연결을 막았다.
    pub(super) const EPERM: i32 = 1;
    /// 기계가 네트워크에 붙어 있지 않다.
    pub(super) const ENONET: i32 = 64;
    /// 프로토콜 오류.
    pub(super) const EPROTO: i32 = 71;
    /// 프로토콜을 쓸 수 없다.
    pub(super) const ENOPROTOOPT: i32 = 92;
    /// 지원하지 않는 동작.
    pub(super) const EOPNOTSUPP: i32 = 95;
    /// 네트워크가 내려가 있다.
    pub(super) const ENETDOWN: i32 = 100;
    /// 네트워크에 닿을 수 없다.
    pub(super) const ENETUNREACH: i32 = 101;
    /// 수락하기 전에 연결이 끊겼다.
    pub(super) const ECONNABORTED: i32 = 103;
    /// 상대가 연결을 리셋했다. accept(2)에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const ECONNRESET: i32 = 104;
    /// 연결이 거절됐다. accept(2)에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const ECONNREFUSED: i32 = 111;
    /// 호스트가 내려가 있다.
    pub(super) const EHOSTDOWN: i32 = 112;
    /// 호스트에 닿을 수 없다.
    pub(super) const EHOSTUNREACH: i32 = 113;

    pub(super) const PER_CONNECTION: &[i32] = &[
        EPERM,
        ENONET,
        EPROTO,
        ENOPROTOOPT,
        EOPNOTSUPP,
        ENETDOWN,
        ENETUNREACH,
        ECONNABORTED,
        ECONNRESET,
        ECONNREFUSED,
        EHOSTDOWN,
        EHOSTUNREACH,
    ];
}

/// macOS에는 ENONET이 없다. 나머지는 Linux와 같은 오류이고 번호만 다르다.
#[cfg(target_os = "macos")]
mod errno {
    /// 허용되지 않은 동작.
    pub(super) const EPERM: i32 = 1;
    /// 프로토콜을 쓸 수 없다.
    pub(super) const ENOPROTOOPT: i32 = 42;
    /// 네트워크가 내려가 있다.
    pub(super) const ENETDOWN: i32 = 50;
    /// 네트워크에 닿을 수 없다.
    pub(super) const ENETUNREACH: i32 = 51;
    /// 수락하기 전에 연결이 끊겼다.
    pub(super) const ECONNABORTED: i32 = 53;
    /// 상대가 연결을 리셋했다. accept(2)에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const ECONNRESET: i32 = 54;
    /// 연결이 거절됐다. accept(2)에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const ECONNREFUSED: i32 = 61;
    /// 호스트가 내려가 있다.
    pub(super) const EHOSTDOWN: i32 = 64;
    /// 호스트에 닿을 수 없다.
    pub(super) const EHOSTUNREACH: i32 = 65;
    /// 프로토콜 오류.
    pub(super) const EPROTO: i32 = 100;
    /// 지원하지 않는 동작.
    pub(super) const EOPNOTSUPP: i32 = 102;

    pub(super) const PER_CONNECTION: &[i32] = &[
        EPERM,
        ENOPROTOOPT,
        ENETDOWN,
        ENETUNREACH,
        ECONNABORTED,
        ECONNRESET,
        ECONNREFUSED,
        EHOSTDOWN,
        EHOSTUNREACH,
        EPROTO,
        EOPNOTSUPP,
    ];
}

/// Windows의 accept는 Linux와 달리 수락하려던 연결에 걸려 있던 네트워크 오류를 돌려주지 않는다.
/// 마이크로소프트의 accept 문서에 적힌 오류 가운데 연결 하나에 그치는 것은 WSAECONNRESET("An incoming
/// connection was indicated, but was subsequently terminated by the remote peer prior to accepting the
/// call") 하나다. WSAECONNABORTED와 WSAECONNREFUSED는 그 문서에 없지만, 유닉스 쪽과 같은 이유로
/// 조심하는 뜻에서 함께 둔다. 같은 문서의 WSAENETDOWN("The network subsystem has failed"), WSAEMFILE,
/// WSAENOBUFS는 연결 하나의 일이 아니므로 여기에 없고, 쉬었다가 다시 수락한다. 번호가
/// `windows-sys`의 값과 같은지는 테스트가 확인한다.
#[cfg(windows)]
mod errno {
    /// 수락하기 전에 연결이 끊겼다. accept 문서에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const WSAECONNABORTED: i32 = 10053;
    /// 수락하기 전에 상대가 연결을 끊었다.
    pub(super) const WSAECONNRESET: i32 = 10054;
    /// 연결이 거절됐다. accept 문서에는 없지만 조심하는 뜻에서 둔다.
    pub(super) const WSAECONNREFUSED: i32 = 10061;

    pub(super) const PER_CONNECTION: &[i32] = &[WSAECONNABORTED, WSAECONNRESET, WSAECONNREFUSED];
}

/// 그 밖의 유닉스는 번호를 확인하지 않았다. 모든 오류를 "쉬었다가 다시 수락하는" 쪽으로 다루므로 수락이
/// 멈추지는 않는다.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod errno {
    pub(super) const PER_CONNECTION: &[i32] = &[];
}

/// accept가 낸 오류가 수락하려던 연결 하나에 그치는 것인가. 그렇다면 그 연결만 건너뛰고 곧바로 다음
/// 연결을 수락한다. 아니면(파일 디스크립터나 메모리가 모자란 경우 등) 쉬었다가 다시 수락한다.
/// io_uring 길의 accept 완료도 이것으로 가른다.
pub(crate) fn is_per_connection(error: &io::Error) -> bool {
    error
        .raw_os_error()
        .is_some_and(|code| errno::PER_CONNECTION.contains(&code))
}

/// 한 번 수락한 결과([`Listener::accept_one`]).
pub(crate) enum Accept {
    /// 이 스레드가 맡을 연결.
    Local(TcpStream),
    /// `thread`번 스레드에 넘길 연결.
    Remote { thread: usize, stream: TcpStream },
    /// 수락할 연결이 더 없다(WouldBlock).
    Drained,
    /// 신호로 끊겼거나 연결 하나에 그치는 오류가 나서 그 연결을 건너뛰었다. 곧바로 다시 수락해도 된다.
    Skipped,
    /// 연결 하나에 그치지 않는 오류(파일 디스크립터 부족 등). 곧바로 다시 수락해도 같은 결과일 수 있다.
    Failed(io::Error),
}

pub(crate) struct Listener {
    // Builder::listen을 부른 순서.
    index: usize,
    inner: TcpListener,
}

impl Listener {
    /// 주소에 묶어 리슨하기 시작한다. 소켓은 논블로킹이다.
    pub(crate) fn bind(index: usize, addr: SocketAddr) -> io::Result<Listener> {
        Ok(Listener {
            index,
            inner: TcpListener::bind(addr)?,
        })
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// [`Builder::listen`](crate::Builder::listen)을 부른 순서.
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    /// 리슨 소켓을 이 토큰의 읽기로 등록한다.
    pub(crate) fn register_token(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        registry.register(&mut self.inner, token, Interest::READABLE)
    }

    /// 연결을 하나 수락하고 맡을 스레드를 고른다. 런타임이 받은 연결의 순번으로 돌아가며 고르고(`assign`),
    /// 소켓 수를 세면(`count_sources`) 그 순번의 스레드부터 훑어 센 수가 가장 작은 스레드를 고른다
    /// (`fewest`). 고른 스레드가 `thread`(이 스레드)이면 [`Accept::Local`], 아니면 [`Accept::Remote`]다.
    ///
    /// 연결을 넘기는 일, 핸들러를 부르는 일, 재시도 타이머와 다음 차례는 부르는 쪽이 정한다.
    pub(crate) fn accept_one<M>(
        &self,
        handle: &Handle<M>,
        thread: usize,
        count_sources: bool,
    ) -> Accept {
        match self.inner.accept() {
            Ok((stream, _peer)) => {
                let start = assign(handle.next_accepted(), handle.threads());
                let chosen = if count_sources {
                    // 다른 스레드가 읽는 동안 바꾼 값은 그대로 받아들인다(값은 대략이다).
                    let sources = handle.sources();
                    fewest(sources.len(), start, |thread| {
                        sources[thread].load(Ordering::Relaxed)
                    })
                } else {
                    start
                };
                if chosen == thread {
                    Accept::Local(stream)
                } else {
                    Accept::Remote {
                        thread: chosen,
                        stream,
                    }
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => Accept::Drained,
            // 신호로 끊긴 호출은 다시 부르고, 연결 하나에 그치는 오류는 그 연결만 건너뛴다.
            Err(error) if error.kind() == ErrorKind::Interrupted => Accept::Skipped,
            Err(error) if is_per_connection(&error) => Accept::Skipped,
            Err(error) => Accept::Failed(error),
        }
    }
}

/// 수락한 연결을 `thread`번 스레드의 메시지 큐에 넣는다. 소켓 수를 셀 때는 넣기 전에 그 스레드의 셈에 더해
/// 두어, 받는 스레드가 아직 꺼내지 않은 연결도 다음 연결을 고를 때 셈에 들게 한다. 맡을 스레드가 이미
/// 끝났으면(런타임이 멈추는 중) 연결은 돌아와 여기서 닫히고 셈에서 다시 뺀다.
pub(crate) fn hand_over<M>(
    handle: &Handle<M>,
    count_sources: bool,
    thread: usize,
    listener: usize,
    stream: TcpStream,
) {
    if count_sources {
        handle.add_source(thread);
    }
    let posted = handle.post(thread, Mail::Accepted { listener, stream });
    if posted.is_err() && count_sources {
        handle.remove_source(thread);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 슬라이스의 값으로 고른다.
    fn pick(counts: &[usize], start: usize) -> usize {
        fewest(counts.len(), start, |thread| counts[thread])
    }

    #[test]
    fn fewest_picks_the_smallest_count() {
        assert_eq!(pick(&[3, 1, 2], 0), 1);
        // 시작점과 상관없이 가장 작은 값이 하나뿐이면 그 스레드다.
        assert_eq!(pick(&[3, 1, 2], 2), 1);
        assert_eq!(pick(&[5, 4, 0, 4], 3), 2);
    }

    #[test]
    fn fewest_breaks_ties_from_the_start() {
        let counts = [2, 1, 3, 1];
        assert_eq!(pick(&counts, 0), 1);
        assert_eq!(pick(&counts, 1), 1);
        assert_eq!(pick(&counts, 2), 3);
        assert_eq!(pick(&counts, 3), 3);
        // 모두 같으면 시작점 그대로라서, 시작점을 하나씩 옮기면 돌아가며 고른다.
        for start in 0..3 {
            assert_eq!(pick(&[4, 4, 4], start), start);
        }
    }

    #[test]
    fn fewest_with_one_thread_is_that_thread() {
        assert_eq!(pick(&[0], 0), 0);
        assert_eq!(pick(&[7], 0), 0);
    }

    // 손으로 적은 번호가 이 플랫폼의 값과 같아야 한다.
    #[test]
    #[cfg(target_os = "linux")]
    fn errno_numbers_match_the_platform() {
        assert_eq!(errno::EPERM, libc::EPERM);
        assert_eq!(errno::ENONET, libc::ENONET);
        assert_eq!(errno::EPROTO, libc::EPROTO);
        assert_eq!(errno::ENOPROTOOPT, libc::ENOPROTOOPT);
        assert_eq!(errno::EOPNOTSUPP, libc::EOPNOTSUPP);
        assert_eq!(errno::ENETDOWN, libc::ENETDOWN);
        assert_eq!(errno::ENETUNREACH, libc::ENETUNREACH);
        assert_eq!(errno::ECONNABORTED, libc::ECONNABORTED);
        assert_eq!(errno::ECONNRESET, libc::ECONNRESET);
        assert_eq!(errno::ECONNREFUSED, libc::ECONNREFUSED);
        assert_eq!(errno::EHOSTDOWN, libc::EHOSTDOWN);
        assert_eq!(errno::EHOSTUNREACH, libc::EHOSTUNREACH);
        assert_eq!(errno::PER_CONNECTION.len(), 12);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn errno_numbers_match_the_platform() {
        assert_eq!(errno::EPERM, libc::EPERM);
        assert_eq!(errno::ENOPROTOOPT, libc::ENOPROTOOPT);
        assert_eq!(errno::ENETDOWN, libc::ENETDOWN);
        assert_eq!(errno::ENETUNREACH, libc::ENETUNREACH);
        assert_eq!(errno::ECONNABORTED, libc::ECONNABORTED);
        assert_eq!(errno::ECONNRESET, libc::ECONNRESET);
        assert_eq!(errno::ECONNREFUSED, libc::ECONNREFUSED);
        assert_eq!(errno::EHOSTDOWN, libc::EHOSTDOWN);
        assert_eq!(errno::EHOSTUNREACH, libc::EHOSTUNREACH);
        assert_eq!(errno::EPROTO, libc::EPROTO);
        assert_eq!(errno::EOPNOTSUPP, libc::EOPNOTSUPP);
        assert_eq!(errno::PER_CONNECTION.len(), 11);
    }

    #[test]
    #[cfg(windows)]
    fn errno_numbers_match_the_platform() {
        use windows_sys::Win32::Networking::WinSock;

        assert_eq!(errno::WSAECONNABORTED, WinSock::WSAECONNABORTED);
        assert_eq!(errno::WSAECONNRESET, WinSock::WSAECONNRESET);
        assert_eq!(errno::WSAECONNREFUSED, WinSock::WSAECONNREFUSED);
        assert_eq!(errno::PER_CONNECTION.len(), 3);
    }

    #[test]
    #[cfg(unix)]
    fn errors_of_one_connection_do_not_pause_accepting() {
        // 수락하기 전에 상대가 끊은 연결, 방화벽이 막은 연결, Linux가 accept로 돌려주는 그 연결의 네트워크 오류.
        for code in [
            libc::ECONNABORTED,
            libc::ECONNRESET,
            libc::ECONNREFUSED,
            libc::EPERM,
            libc::ENETDOWN,
            libc::EPROTO,
            libc::ENOPROTOOPT,
            libc::EHOSTDOWN,
            libc::EHOSTUNREACH,
            libc::EOPNOTSUPP,
            libc::ENETUNREACH,
            #[cfg(target_os = "linux")]
            libc::ENONET,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(windows)]
    fn errors_of_one_connection_do_not_pause_accepting() {
        use windows_sys::Win32::Networking::WinSock;

        // 수락하기 전에 상대가 끊은 연결.
        for code in [
            WinSock::WSAECONNRESET,
            WinSock::WSAECONNABORTED,
            WinSock::WSAECONNREFUSED,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(unix)]
    fn resource_errors_pause_accepting() {
        // 파일 디스크립터, 버퍼, 메모리가 모자란 경우는 곧바로 다시 받아도 같은 오류다.
        for code in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            let error = io::Error::from_raw_os_error(code);
            assert!(!is_per_connection(&error), "{error}");
        }
        // 그 밖의 오류와 errno가 없는 오류도 쉬었다가 다시 수락한다. EACCES는 EPERM과 같은 종류
        // (PermissionDenied)로 보이지만 연결 하나의 일이 아니다.
        for error in [
            io::Error::from_raw_os_error(libc::EACCES),
            io::Error::from_raw_os_error(libc::EINVAL),
            io::Error::from(ErrorKind::PermissionDenied),
            io::Error::from(ErrorKind::ConnectionAborted),
        ] {
            assert!(!is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(windows)]
    fn resource_errors_pause_accepting() {
        use windows_sys::Win32::Networking::WinSock;

        // 소켓 핸들이나 버퍼가 모자란 경우와 네트워크 전체가 내려간 경우는 곧바로 다시 받아도 같은 오류다.
        for code in [
            WinSock::WSAEMFILE,
            WinSock::WSAENOBUFS,
            WinSock::WSAENETDOWN,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(!is_per_connection(&error), "{error}");
        }
        // 그 밖의 오류와 OS 오류 번호가 없는 오류도 쉬었다가 다시 수락한다.
        for error in [
            io::Error::from_raw_os_error(WinSock::WSAEACCES),
            io::Error::from_raw_os_error(WinSock::WSAEINVAL),
            io::Error::from(ErrorKind::ConnectionReset),
            io::Error::from(ErrorKind::ConnectionAborted),
        ] {
            assert!(!is_per_connection(&error), "{error}");
        }
    }
}
