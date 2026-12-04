//! 커널 판 보기: multishot 받기의 깨움을 잃는 커널에서는 io_uring 길을 쓰지 않는다.
//!
//! 커널 `io_uring/poll.c`의 `io_poll_check_events`는 깨움이 둘 쌓였을 때 데이터만 읽고 깨움 수를 모두 뺐다.
//! 상대가 보내자마자 끊으면 끊김(HUP)을 다시 보지 못해, multishot 받기가 EOF를 영영 받지 못하고 연결이 멈춘다
//! (upstream a68ed2df7213, liburing issue #1549). 고침이 처음 든 판은 계열마다 다르다([`fixed`]).
//!
//! 같은 부하 테스트(`run::tests::stress`)를 같은 기계에서 돌린 결과: 6.12.77은 10번 모두 멈췄고, 6.12.110과
//! 6.12.115는 10번 모두 통과했다.
//!
//! 한 번 받기만 쓰는 io_uring 길은 poll 길과 CPU가 비슷해서, multishot만 끄지 않고 길을 통째로 쓰지 않는다.

use super::unavailable;
use std::ffi::CStr;
use std::io;

/// 이 커널에서 io_uring 길을 써도 되는지 본다. 안 되면 `io_uring unavailable: kernel: <이유>`다.
pub(crate) fn check() -> io::Result<()> {
    let release = release()?;
    let (major, minor, patch) = parse(&release);
    if fixed(major, minor, patch) {
        return Ok(());
    }
    Err(unavailable(
        "kernel",
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!(
                "Linux {release} can lose a multishot receive wakeup \
                 (fixed in 6.1.175, 6.6.140, 6.12.86, 6.18.20, 6.19.10 and 7.0)"
            ),
        ),
    ))
}

/// 고침이 든 판인가. 고침이 들어간 계열만 알고, 그 밖의 계열(6.2~6.5, 6.7~6.11, 6.13~6.17)은 고쳐지지 않은 채
/// 끝났으므로 아니다. 판 번호만 보므로, 배포판이 고침을 따로 넣은 더 낮은 판은 poll 길로 돈다.
pub(crate) fn fixed(major: u32, minor: u32, patch: u32) -> bool {
    match (major, minor) {
        (6, 1) => patch >= 175,
        (6, 6) => patch >= 140,
        (6, 12) => patch >= 86,
        (6, 18) => patch >= 20,
        (6, 19) => patch >= 10,
        (major, _) => major >= 7,
    }
}

/// `uname`의 release(`6.12.115-140.213.amzn2023.x86_64` 꼴)에서 앞의 세 수를 읽는다. 없는 수는 0이다.
pub(crate) fn parse(release: &str) -> (u32, u32, u32) {
    let mut numbers = release
        .split(|c: char| !c.is_ascii_digit())
        .map(|number| number.parse().unwrap_or(0));
    let mut next = || numbers.next().unwrap_or(0);
    (next(), next(), next())
}

/// `uname`의 release.
pub(crate) fn release() -> io::Result<String> {
    // SAFETY: `utsname`은 글자 배열뿐이라 0으로 채운 값이 유효하다.
    let mut name: libc::utsname = unsafe { std::mem::zeroed() };
    // SAFETY: 살아 있는 지역 값을 가리키고, `uname`은 그 구조체만 채운다.
    if unsafe { libc::uname(&mut name) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `uname`이 성공하면 `release`는 배열 안에서 NUL로 끝난다.
    let release = unsafe { CStr::from_ptr(name.release.as_ptr()) };
    Ok(release.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::{fixed, parse};

    #[test]
    fn release_strings_are_parsed() {
        for (release, expected) in [
            ("6.12.115-140.213.amzn2023.x86_64", (6, 12, 115)),
            ("6.12.54-linuxkit", (6, 12, 54)),
            ("6.12.113", (6, 12, 113)),
            ("7.0.0-1020-azure", (7, 0, 0)),
            ("7.4.0-rc5", (7, 4, 0)),
            ("6.18", (6, 18, 0)),
            ("", (0, 0, 0)),
        ] {
            assert_eq!(parse(release), expected, "{release}");
        }
    }

    #[test]
    fn only_kernels_with_the_fix_pass() {
        // 계열마다 고침이 처음 든 판과 그 바로 앞 판.
        for (major, minor, first) in [
            (6, 1, 175),
            (6, 6, 140),
            (6, 12, 86),
            (6, 18, 20),
            (6, 19, 10),
        ] {
            assert!(fixed(major, minor, first), "{major}.{minor}.{first}");
            assert!(
                fixed(major, minor, first + 1),
                "{major}.{minor}.{}",
                first + 1
            );
            assert!(
                !fixed(major, minor, first - 1),
                "{major}.{minor}.{}",
                first - 1
            );
        }
        // 고침이 들어가지 않고 끝난 계열과 io_uring 길의 하한(6.1) 아래.
        for (major, minor, patch) in [
            (6, 0, 999),
            (6, 5, 13),
            (6, 11, 11),
            (6, 17, 13),
            (5, 15, 200),
        ] {
            assert!(!fixed(major, minor, patch), "{major}.{minor}.{patch}");
        }
        // 7.0은 고침을 담고 나왔다.
        for (major, minor, patch) in [(7, 0, 0), (7, 3, 7), (8, 0, 0)] {
            assert!(fixed(major, minor, patch), "{major}.{minor}.{patch}");
        }
    }
}
