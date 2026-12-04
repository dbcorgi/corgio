//! Kernel version check: the io_uring path is not used on kernels that lose multishot receive wakeups.
//!
//! In the kernel's `io_uring/poll.c`, `io_poll_check_events` read only the data and subtracted the whole wakeup
//! count when two wakeups had piled up. If the peer closed right after sending, the hangup (HUP) was not seen
//! again, so the multishot receive never got EOF and the connection got stuck
//! (upstream a68ed2df7213, liburing issue #1549). The first version with the fix differs per series ([`fixed`]).
//!
//! Results of the same load test (`run::tests::stress`) on the same machine: 6.12.77 got stuck in all 10 runs,
//! and 6.12.110 and 6.12.115 passed all 10 runs.
//!
//! An io_uring path that uses only one-shot receives costs about the same CPU as the poll path, so instead of
//! turning off only multishot, the whole path is not used.

use super::unavailable;
use std::ffi::CStr;
use std::io;

/// Checks whether the io_uring path may be used on this kernel. If not, the error is
/// `io_uring unavailable: kernel: <reason>`.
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

/// Whether the version has the fix. Only the series that received the fix are known; the other series
/// (6.2~6.5, 6.7~6.11, 6.13~6.17) ended without the fix, so they do not. Only the version number is checked, so a
/// lower version into which a distribution backported the fix runs on the poll path.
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

/// Reads the first three numbers from `uname`'s release (in the form `6.12.115-140.213.amzn2023.x86_64`).
/// A missing number is 0.
pub(crate) fn parse(release: &str) -> (u32, u32, u32) {
    let mut numbers = release
        .split(|c: char| !c.is_ascii_digit())
        .map(|number| number.parse().unwrap_or(0));
    let mut next = || numbers.next().unwrap_or(0);
    (next(), next(), next())
}

/// `uname`'s release.
pub(crate) fn release() -> io::Result<String> {
    // SAFETY: `utsname` holds only character arrays, so an all-zero value is valid.
    let mut name: libc::utsname = unsafe { std::mem::zeroed() };
    // SAFETY: It points to a live local value, and `uname` fills only that struct.
    if unsafe { libc::uname(&mut name) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: When `uname` succeeds, `release` ends with NUL inside the array.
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
        // The first version with the fix in each series, and the version right before it.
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
        // Series that ended without the fix, and versions below the io_uring path's minimum (6.1).
        for (major, minor, patch) in [
            (6, 0, 999),
            (6, 5, 13),
            (6, 11, 11),
            (6, 17, 13),
            (5, 15, 200),
        ] {
            assert!(!fixed(major, minor, patch), "{major}.{minor}.{patch}");
        }
        // 7.0 shipped with the fix.
        for (major, minor, patch) in [(7, 0, 0), (7, 3, 7), (8, 0, 0)] {
            assert!(fixed(major, minor, patch), "{major}.{minor}.{patch}");
        }
    }
}
